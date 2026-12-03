/**
 * 8A-2B-12B P0 — správa vlastního dvoufázového ověření (zapnutí, nové záložní kódy), reset MFA správcem, export
 * osobních údajů a „zapomenout uživatele“. Vyhrazení uživatelé a1-mfa a a1-forget — ostatní testy neovlivní.
 * Testy na sebe navazují (uživatel si MFA zapne, správce mu ho zruší), proto běží sériově.
 */
import fs from "node:fs";
import path from "node:path";
import { test, expect, authFile } from "../support/fixtures";
import { USERS } from "../support/data";
import { ARTIFACTS_DIR } from "../support/env";
import { totp } from "../support/totp";

test.describe.configure({ mode: "serial" });

test.describe("vlastní dvoufázové ověření (uživatel bez povinného MFA)", () => {
  test.use({ storageState: authFile("a1-mfa") });

  test("@smoke uživatel si MFA zapne a vygeneruje nové záložní kódy; staré přestanou platit", async ({ page }) => {
    await page.goto("/account/security");
    await expect(page.getByTestId("account-mfa-status")).toHaveAttribute("data-enabled", "false");
    await page.getByRole("button", { name: "Zapnout dvoufázové ověření" }).click();
    const secret = (await page.getByTestId("account-mfa-secret").innerText()).trim();
    await page.getByTestId("account-mfa-code").fill(totp(secret));
    await page.getByRole("button", { name: "Potvrdit a zapnout" }).click();
    await expect(page.getByTestId("account-mfa-codes").locator("li")).toHaveCount(10);
    const first = await page.getByTestId("account-mfa-codes").locator("li").allInnerTexts();
    expect(first).toHaveLength(10);
    await page.getByRole("button", { name: "Kódy mám uložené" }).click();
    await expect(page.getByTestId("account-mfa-codes")).toHaveCount(0);
    await expect(page.getByTestId("account-mfa-status")).toHaveAttribute("data-enabled", "true");
    await expect(page.getByTestId("account-mfa-left")).toHaveText("10");
    await expect(page.getByRole("button", { name: "Vypnout" })).toBeVisible();           // u této role není MFA povinné

    // Nové záložní kódy: potvrzení kódem DALŠÍHO časového kroku (kód aktuálního kroku spotřeboval zápis).
    await page.getByRole("button", { name: "Vygenerovat nové záložní kódy" }).click();
    await page.getByTestId("account-mfa-code").fill(totp(secret, Date.now() + 30_000));
    await page.getByRole("button", { name: "Vygenerovat nové kódy" }).click();
    await expect(page.getByTestId("account-mfa-codes").locator("li")).toHaveCount(10);
    const second = await page.getByTestId("account-mfa-codes").locator("li").allInnerTexts();
    expect(second).toHaveLength(10);
    expect(second.filter((code) => first.includes(code))).toHaveLength(0);              // staré kódy už nejsou mezi platnými
    await page.screenshot({ path: path.join(ARTIFACTS_DIR, "screenshots", "30-account-mfa.png"), fullPage: true });
  });
});

test.describe("správa uživatelů: MFA, export a zapomenutí (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("správce zruší MFA uživatele", async ({ page, api }) => {
    const admin = await api("a-admin");
    const users = await admin.get<{ id: string; email: string; mfa_enabled: boolean }[]>("/api/users");
    expect(users.find((u) => u.email === USERS["a1-mfa"].email)?.mfa_enabled).toBe(true);
    await page.goto("/admin/users");
    const actions = page.getByTestId(`user-privacy-${USERS["a1-mfa"].email}`);
    await actions.getByRole("button", { name: /Zrušit dvoufázové ověření/ }).click();
    await expect(actions.getByRole("status")).toContainText("Dvoufázové ověření bylo zrušeno");
    await expect(actions.getByRole("button", { name: /Zrušit dvoufázové ověření/ })).toHaveCount(0);
    const after = await admin.get<{ email: string; mfa_enabled: boolean }[]>("/api/users");
    expect(after.find((u) => u.email === USERS["a1-mfa"].email)?.mfa_enabled).toBe(false);
  });

  test("export osobních údajů a zapomenutí uživatele", async ({ page, api }) => {
    const email = USERS["a1-forget"].email;
    await page.goto("/admin/users");
    const actions = page.getByTestId(`user-privacy-${email}`);
    const download = page.waitForEvent("download");
    await actions.getByRole("button", { name: /Exportovat osobní údaje/ }).click();
    const file = await download;
    expect(file.suggestedFilename()).toMatch(/^osobni-udaje-.*\.json$/);
    const saved = path.join(ARTIFACTS_DIR, "screenshots", "31-personal-data-export.json");
    await file.saveAs(saved);
    const exported = JSON.parse(fs.readFileSync(saved, "utf8"));
    expect(exported.profile.email).toBe(email);
    expect(exported.role).toBe("READ_ONLY");
    expect(JSON.stringify(exported)).not.toContain("hashed_password");

    await actions.getByRole("button", { name: /Zapomenout uživatele/ }).click();
    const confirm = page.getByTestId("forget-confirm");
    await expect(confirm.getByRole("button", { name: "Ano, zapomenout uživatele" })).toBeDisabled();   // dokud e-mail nesedí
    await confirm.getByLabel("Potvrzení e-mailem").fill(email);
    await page.screenshot({ path: path.join(ARTIFACTS_DIR, "screenshots", "32-forget-user.png"), fullPage: true });
    await confirm.getByRole("button", { name: "Ano, zapomenout uživatele" }).click();
    await expect(page.getByText(email, { exact: true })).toHaveCount(0);                 // e-mail zmizel ze seznamu
    await expect(page.locator("[data-testid^='user-forgotten-']").first()).toBeVisible();

    const admin = await api("a-admin");
    const users = await admin.get<{ email: string; forgotten: boolean; is_active: boolean }[]>("/api/users");
    const forgotten = users.filter((u) => u.forgotten);
    expect(forgotten).toHaveLength(1);
    expect(forgotten[0].email).toMatch(/^forgotten-[0-9a-f]{12}@invalid\.example$/);
    expect(forgotten[0].is_active).toBe(false);
    // Bezpečnostní události o obou akcích jsou v auditu.
    await page.goto("/audit");
    await page.getByTestId("audit-category").selectOption("SECURITY");
    await expect(page.locator("td[data-category='SECURITY']", { hasText: "USER_FORGOTTEN" }).first()).toBeVisible();
    await expect(page.locator("td[data-category='SECURITY']", { hasText: "PERSONAL_DATA_EXPORTED" }).first()).toBeVisible();
  });
});
