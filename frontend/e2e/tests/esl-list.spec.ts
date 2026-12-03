/**
 * PERF-2B P0 — stránkovaný seznam ESL a přiřazení bez celého seznamu tenantu.
 * Síťové aserce: žádné GET /api/products/{id} kvůli řádkům, žádné nestránkované GET /api/esl.
 */
import type { Page, Request } from "@playwright/test";
import { test, expect, authFile } from "../support/fixtures";
import { DEVICES, PRODUCTS, STORES, uniq } from "../support/data";

const PRODUCT_DETAIL = /\/api\/products\/[0-9a-f-]{36}$/;

function recordApi(page: Page): Request[] {
  const seen: Request[] = [];
  page.on("request", (r) => {
    if (new URL(r.url()).pathname.startsWith("/api/")) seen.push(r);
  });
  return seen;
}

function eslCollectionRequests(requests: Request[]): URL[] {
  return requests.map((r) => new URL(r.url())).filter((u) => u.pathname === "/api/esl");
}

test.describe("P0 ESL seznam (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("@smoke stránkování, hledání, souhrn produktu bez product N+1, update obnoví stránku", async ({ page, api }) => {
    const admin = await api("a-admin");
    const store = await admin.store(STORES.A1);
    const prefix = uniq("E2E-PG");
    for (let i = 0; i < 26; i++) {
      const res = await admin.raw("POST", "/api/esl", {
        hardware_id: `${prefix}-${String(i).padStart(2, "0")}`, store_id: store.id, adapter_type: "simulator",
      });
      expect(res.ok()).toBe(true);
    }
    const requests = recordApi(page);

    await page.goto("/esl");
    const priceRow = page.getByTestId(`esl-row-${DEVICES.A1_PRICE}`);
    await expect(priceRow).toBeVisible();
    await expect(priceRow).toContainText(PRODUCTS.PRICE.name);  // souhrn produktu přímo z GET /api/esl

    await page.getByRole("combobox", { name: "Počet ESL na stránku" }).selectOption("25");
    await page.getByRole("searchbox", { name: "Hledat ESL" }).fill(prefix);
    await expect(page.getByTestId("esl-page-range")).toHaveText("1–25 z 26");
    await expect(page.getByTestId(/^esl-row-/)).toHaveCount(25);
    await page.getByRole("button", { name: "Další stránka" }).click();
    await expect(page.getByTestId("esl-page-range")).toHaveText("26–26 z 26");
    await expect(page.getByTestId(`esl-row-${prefix}-25`)).toBeVisible();
    await expect(page.getByRole("button", { name: "Další stránka" })).toBeDisabled();
    await page.getByRole("button", { name: "Předchozí stránka" }).click();
    await expect(page.getByTestId("esl-page-range")).toHaveText("1–25 z 26");

    // změna filtru vrací na 1. stránku
    await page.getByRole("button", { name: "Další stránka" }).click();
    await expect(page.getByTestId("esl-page-range")).toHaveText("26–26 z 26");
    await page.getByRole("searchbox", { name: "Hledat ESL" }).fill(DEVICES.A1_PRICE);
    await expect(page.getByTestId("esl-page-range")).toHaveText("1–1 z 1");

    // mutace: Update obnoví aktuální stránku (bez stahování celého seznamu)
    const before = eslCollectionRequests(requests).length;
    await priceRow.getByRole("button", { name: "Update" }).click();
    await expect.poll(() => eslCollectionRequests(requests).length).toBeGreaterThan(before);
    await expect(priceRow).toContainText("IN_SYNC");

    expect(requests.filter((r) => PRODUCT_DETAIL.test(new URL(r.url()).pathname))).toHaveLength(0);
    for (const url of eslCollectionRequests(requests)) {
      const limit = Number(url.searchParams.get("limit"));
      expect(limit, url.search).toBeGreaterThan(0);
      expect(limit, url.search).toBeLessThanOrEqual(100);
    }
  });
});

test.describe("P0 ESL seznam (store scope)", () => {
  test.use({ storageState: authFile("a1-manager") });

  test("a1-manager: stránka i počet jen z A1, hledání neodhalí A2", async ({ page, api }) => {
    const manager = await api("a1-manager");
    const visible = await manager.json<{ total: number }>("GET", "/api/esl?limit=1");
    await page.goto("/esl");
    await expect(page.getByTestId(`esl-row-${DEVICES.A1_RBAC}`)).toBeVisible();
    await expect(page.getByTestId("esl-page-range")).toContainText(` z ${visible.total}`);
    await page.getByRole("searchbox", { name: "Hledat ESL" }).fill(DEVICES.A2_RBAC);
    await expect(page.getByTestId("esl-page-range")).toHaveText("0–0 z 0");
    await expect(page.getByText("Žádná zařízení neodpovídají filtru.")).toBeVisible();
  });

  test("přiřazení: scanner (Enter) najde přesné ID bez celého seznamu a bez product N+1", async ({ page, api }) => {
    const manager = await api("a1-manager");
    const store = await manager.store(STORES.A1);
    const hardwareId = uniq("E2E-SCAN");
    expect((await manager.raw("POST", "/api/esl", { hardware_id: hardwareId, store_id: store.id, adapter_type: "simulator" })).ok()).toBe(true);
    const requests = recordApi(page);

    await page.goto("/esl/assign");
    const scanner = page.getByRole("textbox", { name: "Hardware ID zařízení" });
    await expect(scanner).toBeFocused();
    await scanner.fill(hardwareId);
    await scanner.press("Enter");
    await expect(page.getByText(hardwareId, { exact: true })).toBeVisible();

    // "Vybrat ze seznamu" = jedna serverem filtrovaná stránka
    await page.getByRole("button", { name: "Vybrat ze seznamu" }).click();
    await page.getByRole("textbox", { name: "Hledat zařízení v seznamu" }).fill(hardwareId);
    // Položka seznamu (jméno začíná hardware ID) — ne tlačítko „Přiřadit <ID> → produkt“, které ID obsahuje také.
    await expect(page.getByRole("button", { name: new RegExp(`^${hardwareId}`) })).toBeVisible();

    await page.getByRole("textbox", { name: "Hledat produkt" }).fill(PRODUCTS.OPER.name);
    await page.getByRole("button", { name: "Hledat", exact: true }).click();
    await page.getByRole("button", { name: new RegExp(`^${PRODUCTS.OPER.name} — `) }).click();
    await page.getByRole("button", { name: new RegExp(`^Přiřadit ${hardwareId} → ${PRODUCTS.OPER.name}`) }).click();
    await expect(page.getByText(`Hotovo — ${hardwareId} přiřazeno`)).toBeVisible();

    const esl = eslCollectionRequests(requests);
    expect(esl.length).toBeGreaterThan(0);
    for (const url of esl) {
      expect(url.searchParams.get("hardware_id") || url.searchParams.get("limit"), url.search).toBeTruthy();
    }
    expect(requests.filter((r) => PRODUCT_DETAIL.test(new URL(r.url()).pathname))).toHaveLength(0);

    // mutace se projeví v seznamu (produkt v řádku)
    await page.goto("/esl");
    await page.getByRole("searchbox", { name: "Hledat ESL" }).fill(hardwareId);
    await expect(page.getByTestId(`esl-row-${hardwareId}`)).toContainText(PRODUCTS.OPER.name);
  });
});
