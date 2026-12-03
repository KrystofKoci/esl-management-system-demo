/**
 * 8A-2B-11 P0 — režim prodejny (odznak, přepnutí s potvrzením), stránka „Porovnání s pokladnou“ a export,
 * export cenové evidence (jen správce) a karta gatewaye, která se nesmí ořezávat (review 9B).
 * Vlastní prodejna s unikátním názvem — ostatní testy neovlivní. Snímky: /artifacts/screenshots.
 */
import fs from "node:fs";
import path from "node:path";
import { test, expect, authFile } from "../support/fixtures";
import { STORES, uniq } from "../support/data";
import { ARTIFACTS_DIR } from "../support/env";

const SHOTS = path.join(ARTIFACTS_DIR, "screenshots");

interface StoreRow { id: string; name: string; dispatch_mode: string }
interface ModePreview { dispatch_mode: string; can_change: boolean }

test.describe("režim prodejny a porovnání s pokladnou (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("@smoke přepnutí režimu přes potvrzovací dialog je vidět v detailu i ve stavu prodejen", async ({ page, api }) => {
    const admin = await api("a-admin");
    const name = uniq("E2E-MODE");
    const store = await admin.json<StoreRow>("POST", "/api/stores", { name, external_id: name });
    expect(store.dispatch_mode).toBe("LIVE");

    await page.goto(`/stores/${store.id}`);
    const mode = page.getByTestId("store-mode");
    await expect(mode.getByTestId("mode-badge")).toHaveAttribute("data-mode", "LIVE");
    await mode.getByTestId("store-mode-switch-SHADOW").click();
    const dialog = page.getByRole("dialog");
    await expect(dialog.getByTestId("store-mode-confirm-count")).toContainText("čekajících operací se zruší");
    await page.screenshot({ path: path.join(SHOTS, "20-store-mode-confirm.png"), fullPage: true });
    await dialog.getByRole("button", { name: "Ano, přepnout" }).click();
    await expect(mode.getByTestId("mode-badge")).toHaveAttribute("data-mode", "SHADOW");
    await expect(mode.getByTestId("store-mode-pending")).toBeVisible();
    expect((await admin.get<ModePreview>(`/api/stores/${store.id}/dispatch-mode`)).dispatch_mode).toBe("SHADOW");
    await page.screenshot({ path: path.join(SHOTS, "21-store-mode-shadow.png"), fullPage: true });

    // Stav prodejen: sloupec a filtr režimu.
    await page.goto("/store-status?mode=SHADOW");
    const row = page.getByTestId(`store-status-row-${name}`);
    await expect(row).toBeVisible();
    await expect(row.getByTestId("mode-badge")).toHaveAttribute("data-mode", "SHADOW");
    await expect(page.getByLabel("Filtr režimu prodejny")).toHaveValue("SHADOW");
    await page.screenshot({ path: path.join(SHOTS, "22-store-status-mode-filter.png"), fullPage: true });
    await page.getByLabel("Filtr režimu prodejny").selectOption("PAUSED");
    await expect(row).toHaveCount(0);

    // Zpět do ostrého provozu — dialog říká, kolik cenovek se aktualizuje.
    await page.goto(`/stores/${store.id}`);
    await page.getByTestId("store-mode-switch-LIVE").click();
    await expect(page.getByTestId("store-mode-confirm-count")).toContainText("Po přepnutí se aktualizuje");
    await page.getByRole("dialog").getByRole("button", { name: "Ano, přepnout" }).click();
    await expect(page.getByTestId("store-mode").getByTestId("mode-badge")).toHaveAttribute("data-mode", "LIVE");
  });

  test("stránka porovnání s pokladnou ukáže rozdíl a exportuje CSV", async ({ page, api }) => {
    const admin = await api("a-admin");
    const name = uniq("E2E-POS");
    const ean = `99${Date.now()}`.slice(0, 13);
    const store = await admin.json<StoreRow>("POST", "/api/stores", { name, external_id: name });
    await admin.json("PUT", "/api/pos/source", {
      kind: "SIMULATED", config: { differences: [{ store: name, ean, kind: "EXTRA", price: "49.90" }] },
    });
    await admin.json("POST", "/api/pos/comparison/run");

    await page.goto(`/stores/${store.id}`);
    await page.getByTestId("store-price-links").getByRole("link", { name: "Porovnání s pokladnou" }).click();
    await expect(page).toHaveURL(new RegExp(`/stores/${store.id}/pos-comparison`));
    // 8A-2B-11P: produkt pokladny bez cenovky není rozdíl — ve výchozím výpisu není, jen pod informačním filtrem.
    const row = page.getByTestId(`pos-row-${ean}`);
    await expect(page.getByTestId("pos-count-parity")).toHaveText("0");
    await expect(row).toHaveCount(0);
    await page.getByTestId("pos-count-unlabelled").click();
    await expect(page.getByLabel("Filtr kategorie rozdílu")).toHaveValue("ONLY_POS");
    await expect(row).toBeVisible();
    await expect(row).toHaveAttribute("data-category", "ONLY_POS");
    await expect(row).toContainText("Bez cenovky");
    await expect(row).toContainText("49,90 Kč");
    await expect(page.getByTestId("pos-count-unlabelled")).toContainText("1 bez cenovky");
    await page.screenshot({ path: path.join(SHOTS, "23-pos-comparison.png"), fullPage: true });

    const download = page.waitForEvent("download");
    await page.getByTestId("pos-export").click();
    const file = await download;
    expect(file.suggestedFilename()).toMatch(/^porovnani-s-pokladnou-.*\.csv$/);
    const saved = path.join(SHOTS, "23-pos-comparison-export.csv");
    await file.saveAs(saved);
    const csv = fs.readFileSync(saved, "utf8");
    expect(csv).toContain("prodejna;druh;kategorie;ean");
    expect(csv).toContain(ean);

    // Ruční spuštění porovnání z UI (jen správce).
    await page.getByTestId("pos-run").click();
    await expect(page.getByTestId("pos-message")).toContainText("Porovnáno");
  });

  test("správce exportuje cenovou evidenci; ostatní ji nevidí", async ({ page, api, browser }) => {
    const admin = await api("a-admin");
    const stores = await admin.get<StoreRow[]>("/api/stores");
    const a1 = stores.find((s) => s.name === STORES.A1)!;
    await page.goto(`/stores/${a1.id}/price-evidence`);
    await page.getByTestId("evidence-load").click();
    await expect(page.getByTestId("evidence-table")).toBeVisible();
    await page.screenshot({ path: path.join(SHOTS, "24-price-evidence.png"), fullPage: true });
    const download = page.waitForEvent("download");
    await page.getByTestId("evidence-export").click();
    const file = await download;
    expect(file.suggestedFilename()).toMatch(/^cenova-evidence-.*\.csv$/);
    const saved = path.join(SHOTS, "24-price-evidence-export.csv");
    await file.saveAs(saved);
    expect(fs.readFileSync(saved, "utf8")).toContain("prodejna;cenovka;ean;produkt;zobrazena_cena");

    const context = await browser.newContext({ storageState: authFile("a1-manager") });
    const other = await context.newPage();
    await other.goto(`/stores/${a1.id}/price-evidence`);
    await expect(other.getByTestId("evidence-forbidden")).toBeVisible();
    const manager = await api("a1-manager");
    expect((await manager.raw("GET", `/api/stores/${a1.id}/price-evidence?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z`)).status()).toBe(403);
    expect((await manager.raw("PUT", `/api/stores/${a1.id}/dispatch-mode`, { mode: "SHADOW" })).status()).toBe(403);
    await context.close();
  });
});

test.describe("karta gatewaye v pohledu prodejny (store manager)", () => {
  test.use({ storageState: authFile("a1-manager"), viewport: { width: 820, height: 900 } });

  test("karta gatewaye se na úzké obrazovce zalomí a neořezává", async ({ page }) => {
    await page.goto("/dashboard");
    const cards = page.getByTestId("store-gateway-card");
    await expect(cards.first()).toBeVisible();
    for (const card of await cards.all()) {
      const fits = await card.evaluate((element) => element.scrollWidth <= element.clientWidth + 1);
      expect(fits).toBe(true);                       // nic nepřetéká mimo kartu
      await expect(card).toContainText("naposledy viděna");
    }
    await page.getByTestId("store-gateways").screenshot({ path: path.join(SHOTS, "25-gateway-card-narrow.png") });
  });
});
