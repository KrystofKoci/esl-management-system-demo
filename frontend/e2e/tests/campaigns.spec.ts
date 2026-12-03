/**
 * E2E-2 P0 Campaigns — DRAFT (store A1 + produkt + promo cena) -> preview -> schedule s
 * potvrzovacím dialogem -> ACTIVE (starts_at o 2 min v minulosti, žádné test-only clock API)
 * -> beat reconcile propíše promo cenu a PROMO šablonu (AUTO) na ESL -> cancel vrátí BASE
 * -> clone vytvoří nový DRAFT.
 *
 * Čekání na reconcile: E2E_FAST_SCHEDULE spouští reconcile_campaign_render_state každých 10 s;
 * limit 60 s = 6 beat intervalů (reconcile + synchronní update simulátoru) — ne "sleep".
 */
import { Page } from "@playwright/test";
import { test, expect, authFile, POLL } from "../support/fixtures";
import { DEVICES, PRODUCTS, STORES, TEMPLATES, uniq } from "../support/data";

test.use({ storageState: authFile("a1-manager") });

const RECONCILE = { ...POLL, timeout: 60_000 };

/** Lokální čas prohlížeče ve formátu datetime-local (stejná TZ, jakou použije stránka). */
function localInput(page: Page, offsetMinutes: number): Promise<string> {
  return page.evaluate((offset) => {
    const d = new Date(Date.now() + offset * 60_000);
    const p = (n: number) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
  }, offsetMinutes);
}

test("kampaň: DRAFT -> preview -> schedule -> ACTIVE promo na ESL -> cancel BASE -> clone DRAFT", async ({ page, api }) => {
  const manager = await api("a1-manager");
  const device = await manager.device(DEVICES.A1_CAMP);
  expect(device).toMatchObject({ sync_status: "IN_SYNC", actual_price: PRODUCTS.CAMP.price, render_template_role: "BASIC" });
  const name = `E2E Kampaň ${uniq("C")}`;
  const promo = 99.9;

  // --- krok 1: základní údaje
  await page.goto("/campaigns/new");
  await page.getByLabel("Název kampaně").fill(name);
  await page.getByLabel("Začátek").fill(await localInput(page, -2));
  await page.getByLabel("Konec").fill(await localInput(page, 2 * 24 * 60));
  await page.getByRole("button", { name: "Další" }).click();

  // --- krok 2: prodejna A1
  await page.getByRole("checkbox", { name: new RegExp(STORES.A1) }).check();
  await page.getByRole("button", { name: "Další" }).click();

  // --- krok 3: produkt + promo cena
  await page.getByRole("textbox", { name: "Hledat produkt" }).fill(PRODUCTS.CAMP.name);
  await page.getByRole("button", { name: "Hledat", exact: true }).click();
  await page.getByRole("button", { name: new RegExp(`^${PRODUCTS.CAMP.name} — `) }).click();
  await page.getByRole("textbox", { name: `Akční cena pro ${PRODUCTS.CAMP.name}` }).fill(promo.toFixed(2));
  await page.getByRole("button", { name: "Další" }).click();

  // --- krok 4: AUTO šablona -> Náhled (vytvoří DRAFT)
  await expect(page.getByLabel("Šablona")).toHaveValue("");
  await page.getByRole("button", { name: "Náhled" }).click();

  // --- krok 5: preview
  await expect(page.getByText("Krok 5 z 6")).toBeVisible();
  await expect(page.getByText(`Automaticky — ${TEMPLATES.PROMO}`)).toBeVisible();
  const sample = page.getByRole("row", { name: new RegExp(PRODUCTS.CAMP.name) });
  await expect(sample).toContainText(PRODUCTS.CAMP.price.toFixed(2));
  await expect(sample).toContainText(promo.toFixed(2));
  const drafts = await manager.get<{ id: string; name: string; persisted_status: string }[]>("/api/promotions/campaigns");
  const draft = drafts.find((c) => c.name === name);
  expect(draft?.persisted_status).toBe("DRAFT");
  await page.getByRole("button", { name: "Další" }).click();

  // --- krok 6: schedule jen přes potvrzovací dialog
  await page.getByRole("button", { name: "Naplánovat" }).click();
  const confirm = page.getByRole("dialog", { name: "Naplánovat kampaň?" });
  await expect(confirm).toContainText(name);
  expect((await manager.get<{ persisted_status: string }>(`/api/promotions/campaigns/${draft!.id}`)).persisted_status).toBe("DRAFT");
  await confirm.getByRole("button", { name: "Ano, naplánovat kampaň" }).click();
  await expect(page).toHaveURL(new RegExp(`/campaigns/${draft!.id}$`));
  await expect(page.getByRole("heading", { name })).toBeVisible();
  await expect(page.getByText("ACTIVE", { exact: true })).toBeVisible(); // derived badge
  await expect(page.getByRole("definition").filter({ hasText: /^SCHEDULED$/ })).toBeVisible(); // persisted

  // --- reconcile: promo cena + PROMO šablona (AUTO) na ESL, readback IN_SYNC
  await expect
    .poll(async () => {
      const d = await manager.deviceById(device.id);
      return [d.desired_price, d.actual_price, d.sync_status, d.render_template_role];
    }, RECONCILE)
    .toEqual([promo, promo, "IN_SYNC", "PROMO"]);
  expect((await manager.simulator(device.id)).display?.confirmed_price).toBe(promo);

  await page.goto(`/esl/${device.id}`);
  await expect(page.getByTestId("esl-desired-price")).toHaveText(promo.toFixed(2));
  await expect(page.getByTestId("esl-actual-price")).toHaveText(promo.toFixed(2));
  await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
  await expect(page.getByTestId("esl-render-template")).toContainText(`${TEMPLATES.PROMO} v`);
  await expect(page.getByTestId("esl-template-mode")).toHaveText("AUTO");

  // --- cancel -> BASE
  await page.goto(`/campaigns/${draft!.id}`);
  page.once("dialog", (d) => d.accept());
  await page.getByRole("button", { name: "Zrušit kampaň" }).click();
  await expect(page.getByRole("definition").filter({ hasText: /^CANCELLED$/ })).toBeVisible();
  await expect
    .poll(async () => {
      const d = await manager.deviceById(device.id);
      return [d.desired_price, d.actual_price, d.sync_status, d.render_template_role];
    }, RECONCILE)
    .toEqual([PRODUCTS.CAMP.price, PRODUCTS.CAMP.price, "IN_SYNC", "BASIC"]);

  // --- clone -> nový DRAFT
  await page.getByRole("button", { name: "Klonovat" }).click();
  await expect(page).not.toHaveURL(new RegExp(`/campaigns/${draft!.id}$`));
  await expect(page).toHaveURL(/\/campaigns\/[0-9a-f-]{36}$/);
  await expect(page.getByRole("heading", { name: `${name} (kopie)` })).toBeVisible();
  await expect(page.getByRole("definition").filter({ hasText: /^DRAFT$/ })).toBeVisible();
  const cloneId = page.url().split("/").pop()!;
  const clone = await manager.get<{ persisted_status: string; items: { promo_price: number }[] }>(`/api/promotions/campaigns/${cloneId}`);
  expect(clone.persisted_status).toBe("DRAFT");
  expect(clone.items.map((i) => i.promo_price)).toEqual([promo]);
  // Klon (DRAFT) cenu na ESL neovlivní.
  expect((await manager.deviceById(device.id)).desired_price).toBe(PRODUCTS.CAMP.price);
});
