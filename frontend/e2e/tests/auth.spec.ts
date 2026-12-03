/**
 * E2E-2 / SEC-PROD-3 P0 AUTH — skutečné login UI, refresh rotation + reuse detection, logout se
 * server-side revokací, změna hesla a admin reset s povinnou změnou hesla.
 * Testy, které session revokují, používají vlastní novou session (freshSessionContext) nebo
 * vyhrazené uživatele (a1-pwchange, a1-pwreset) — sdílené storageState ostatních testů zůstávají platné.
 */
import { Page } from "@playwright/test";
import { test, expect, authFile, freshSessionContext } from "../support/fixtures";
import { authCall, loginTokens } from "../support/api";
import { USERS, uniq } from "../support/data";
import { E2E_BASE_URL, e2ePassword } from "../support/env";

async function loginViaUi(page: Page, role: keyof typeof USERS, password: string): Promise<void> {
  const user = USERS[role];
  await page.goto("/login");
  await page.getByLabel("Tenant").fill(user.tenant);
  await page.getByLabel("E-mail").fill(user.email);
  await page.getByLabel("Heslo").fill(password);
  await page.getByRole("button", { name: "Přihlásit se" }).click();
}

test.describe("P0 AUTH", () => {
  test("@smoke platný login přes UI vede na dashboard", async ({ page }) => {
    const user = USERS["a1-manager"];
    await loginViaUi(page, "a1-manager", e2ePassword());

    await expect(page).toHaveURL(/\/dashboard$/);
    await expect(page.getByRole("heading", { name: "Dashboard" })).toBeVisible();
    await expect(page.getByText(user.email, { exact: true })).toBeVisible();
    await expect(page.getByText("STORE_MANAGER", { exact: true })).toBeVisible();
  });

  test("špatné heslo zobrazí chybu a zůstane na /login", async ({ page }) => {
    await loginViaUi(page, "a1-manager", `${e2ePassword()}-wrong`);

    await expect(page.getByRole("alert").filter({ hasText: "Neplatný tenant, e-mail nebo heslo" })).toBeVisible();
    await expect(page).toHaveURL(/\/login$/);
    expect(await page.evaluate(() => localStorage.getItem("access_token"))).toBeNull();
  });

  test("@smoke nepřihlášený přístup na /esl přesměruje na /login", async ({ page }) => {
    await page.goto("/esl");
    await expect(page).toHaveURL(/\/login$/);
    await expect(page.getByRole("button", { name: "Přihlásit se" })).toBeVisible();
  });

  test("refresh rotuje token; opětovné použití starého tokenu revokuje celou session", async () => {
    const first = await loginTokens("a1-operator");
    const rotated = await authCall("/api/auth/refresh", first.refresh_token);
    expect(rotated.status).toBe(200);
    const next = rotated.body as { access_token: string; refresh_token: string };
    expect(next.refresh_token).not.toBe(first.refresh_token);
    expect((await authCall("/api/auth/me", next.access_token)).status).toBe(200);

    // Reuse starého (rotovaného) tokenu = možné odcizení -> family revokovaná.
    expect((await authCall("/api/auth/refresh", first.refresh_token)).status).toBe(401);
    expect((await authCall("/api/auth/refresh", next.refresh_token)).status).toBe(401);
    expect((await authCall("/api/auth/me", next.access_token)).status).toBe(401);
  });

  test("logout revokuje session: starý refresh i access token jsou odmítnuty", async ({ browser }) => {
    const session = await freshSessionContext(browser, "a1-readonly");
    try {
      const { page } = session;
      await page.goto("/dashboard");
      await expect(page.getByRole("heading", { name: "Dashboard" })).toBeVisible();
      const refreshBefore = await page.evaluate(() => localStorage.getItem("refresh_token"));
      const accessBefore = await page.evaluate(() => localStorage.getItem("access_token"));
      expect(refreshBefore).toBeTruthy();

      await page.getByRole("button", { name: "Odhlásit se" }).click();
      await expect(page).toHaveURL(/\/login$/);
      expect(await page.evaluate(() => localStorage.getItem("access_token"))).toBeNull();
      expect(await page.evaluate(() => localStorage.getItem("refresh_token"))).toBeNull();

      // Server-side: session je revokovaná.
      expect((await authCall("/api/auth/refresh", refreshBefore!)).status).toBe(401);
      expect((await authCall("/api/auth/me", accessBefore!)).status).toBe(401);

      await page.goto("/dashboard");
      await expect(page).toHaveURL(/\/login$/);
    } finally {
      await session.context.close();
    }
  });

  test("změna hesla: špatné aktuální heslo odmítnuto, po změně odhlášení ze všech sessions", async ({ browser }) => {
    const other = await loginTokens("a1-pwchange");            // druhé "zařízení"
    const session = await freshSessionContext(browser, "a1-pwchange");
    const newPassword = `E2e-Nove-${uniq("P")}`;
    try {
      const { page } = session;
      await page.goto("/dashboard");
      await page.getByRole("link", { name: "Změnit heslo" }).click();
      await expect(page).toHaveURL(/\/change-password$/);

      await page.getByLabel("Aktuální heslo").fill("definitely-wrong-password");
      await page.getByLabel("Nové heslo", { exact: true }).fill(newPassword);
      await page.getByLabel("Nové heslo znovu").fill(newPassword);
      await page.getByRole("button", { name: "Změnit heslo" }).click();
      await expect(page.getByRole("alert").filter({ hasText: "Změna hesla se nezdařila" })).toBeVisible();
      await expect(page).toHaveURL(/\/change-password$/);

      await page.getByLabel("Aktuální heslo").fill(e2ePassword());
      await page.getByRole("button", { name: "Změnit heslo" }).click();
      await expect(page).toHaveURL(/\/login$/);
      await expect(page.getByRole("status")).toContainText("Heslo bylo změněno");
      expect(await page.evaluate(() => localStorage.getItem("refresh_token"))).toBeNull();

      // Všechny sessions uživatele revokované (i ta na "jiném zařízení").
      expect((await authCall("/api/auth/refresh", session.refreshToken)).status).toBe(401);
      expect((await authCall("/api/auth/refresh", other.refresh_token)).status).toBe(401);

      await loginViaUi(page, "a1-pwchange", e2ePassword());
      await expect(page.getByRole("alert").filter({ hasText: "Neplatný tenant, e-mail nebo heslo" })).toBeVisible();
      await loginViaUi(page, "a1-pwchange", newPassword);
      await expect(page).toHaveURL(/\/dashboard$/);
    } finally {
      await session.context.close();
    }
  });

  test.describe("admin reset hesla", () => {
    test.use({ storageState: authFile("a-admin") });

    test("admin reset -> dočasné heslo -> povinná změna -> nové přihlášení", async ({ page, browser }) => {
      const target = USERS["a1-pwreset"];
      const victimSession = await loginTokens("a1-pwreset");

      await page.goto("/admin/users");
      page.once("dialog", (d) => d.accept());
      await page.getByRole("button", { name: `Resetovat heslo uživatele ${target.email}` }).click();
      const tempLocator = page.getByTestId("temporary-password");
      await expect(tempLocator).toHaveText(/^[A-Za-z0-9]{16}$/);
      const temporary = (await tempLocator.textContent())!.trim();

      // Reset revokoval existující sessions cílového uživatele.
      expect((await authCall("/api/auth/refresh", victimSession.refresh_token)).status).toBe(401);

      const context = await browser.newContext({ baseURL: E2E_BASE_URL, ignoreHTTPSErrors: true, locale: "cs-CZ" });
      try {
        const userPage = await context.newPage();
        await loginViaUi(userPage, "a1-pwreset", temporary);
        await expect(userPage).toHaveURL(/\/change-password$/);
        await expect(userPage.getByRole("status")).toContainText("dočasné heslo");
        // Dokud heslo nezmění, aplikace ho vrací na změnu hesla.
        await userPage.goto("/esl");
        await expect(userPage).toHaveURL(/\/change-password$/);

        const finalPassword = `E2e-Final-${uniq("R")}`;
        await userPage.getByLabel("Aktuální heslo").fill(temporary);
        await userPage.getByLabel("Nové heslo", { exact: true }).fill(finalPassword);
        await userPage.getByLabel("Nové heslo znovu").fill(finalPassword);
        await userPage.getByRole("button", { name: "Změnit heslo" }).click();
        await expect(userPage).toHaveURL(/\/login$/);

        await loginViaUi(userPage, "a1-pwreset", finalPassword);
        await expect(userPage).toHaveURL(/\/dashboard$/);
        await expect(userPage.getByRole("heading", { name: "Dashboard" })).toBeVisible();
      } finally {
        await context.close();
      }
    });
  });
});
