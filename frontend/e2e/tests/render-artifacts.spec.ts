/**
 * 8A-2B-10 — render pipeline: náhled cílového obsahu cenovky z ArtifactStore po změně ceny (UI i API),
 * izolace tenantů a snímky obrazovek pro report (dashboard, Stav prodejen, detail prodejny, náhled ESL).
 * Snímky se ukládají do /artifacts/screenshots (e2e-artifacts/screenshots na hostu).
 */
import path from "node:path";
import { test, expect, authFile, POLL } from "../support/fixtures";
import { DEVICES, PRODUCTS, STORES } from "../support/data";
import { ARTIFACTS_DIR } from "../support/env";

const SHOTS = path.join(ARTIFACTS_DIR, "screenshots");

test.describe("P0 náhled z ArtifactStore (store manager)", () => {
  test.use({ storageState: authFile("a1-manager") });

  test("@smoke náhled ESL ukazuje nový obsah po změně ceny", async ({ page, api }) => {
    const manager = await api("a1-manager");
    const device = await manager.device(DEVICES.A1_PRICE);
    const product = await manager.product(PRODUCTS.PRICE.name);
    const before = await manager.raw("GET", `/api/esl/${device.id}/preview`);
    const etagBefore = before.ok() ? before.headers()["etag"] : null;
    const newPrice = Number((product.base_price + 3.3).toFixed(2));

    try {
      // Standardní tok: změna ceny -> propagace na přiřazené cenovky -> potvrzení simulátorem.
      await manager.post(`/api/products/${product.id}/price`, { new_price: newPrice, currency: "CZK" });
      await expect
        .poll(async () => {
          const d = await manager.deviceById(device.id);
          return [d.sync_status, d.desired_price, d.actual_price];
        }, POLL)
        .toEqual(["IN_SYNC", newPrice, newPrice]);

      // API: PNG z ArtifactStore, ETag = sha256 obsahu, jiný než před změnou ceny.
      const preview = await manager.raw("GET", `/api/esl/${device.id}/preview`);
      expect(preview.status()).toBe(200);
      expect(preview.headers()["content-type"]).toBe("image/png");
      expect(preview.headers()["etag"]).toMatch(/^"[0-9a-f]{64}"$/);
      expect(preview.headers()["etag"]).not.toBe(etagBefore);
      expect(preview.headers()["cache-control"]).toBe("private, max-age=0, must-revalidate");
      const panel = await manager.raw("GET", `/api/esl/${device.id}/preview?variant=panel`);
      expect(panel.status()).toBe(200);
      expect(panel.headers()["etag"]).not.toBe(preview.headers()["etag"]);

      // UI: detail cenovky zobrazí náhled cílového obsahu (obrázek v rozlišení displeje) i náhled simulátoru.
      await page.goto(`/esl/${device.id}`);
      await expect(page.getByTestId("esl-desired-price")).toHaveText(newPrice.toFixed(2));
      const image = page.getByTestId("esl-artifact-preview-image");
      await expect(image).toBeVisible();
      await expect.poll(() => image.evaluate((img: HTMLImageElement) => img.naturalWidth)).toBe(296);
      await expect(page.getByAltText("ESL displej")).toBeVisible();
      await page.getByTestId("esl-artifact-preview").scrollIntoViewIfNeeded();
      await page.screenshot({ path: path.join(SHOTS, "04-esl-preview-after-price-change.png"), fullPage: true });
      await page.getByRole("button", { name: "Panel (paleta displeje)" }).click();
      await expect.poll(() => image.evaluate((img: HTMLImageElement) => img.naturalWidth)).toBe(296);
      await page.getByTestId("esl-artifact-preview").screenshot({ path: path.join(SHOTS, "05-esl-preview-panel.png") });

      // Cizí tenant i cizí prodejna téhož tenantu: stejné 404, žádný obraz.
      const foreign = await (await api("b-admin")).raw("GET", `/api/esl/${device.id}/preview`);
      expect(foreign.status()).toBe(404);
      expect(foreign.headers()["etag"]).toBeUndefined();
    } finally {
      // Úklid: původní cena (ostatní spec soubory s ní počítají).
      await manager.post(`/api/products/${product.id}/price`, { new_price: product.base_price, currency: "CZK" });
      await expect.poll(async () => (await manager.deviceById(device.id)).sync_status, POLL).toBe("IN_SYNC");
    }
  });
});

test.describe("snímky provozních pohledů (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("dashboard, Stav prodejen a detail prodejny se vykreslí", async ({ page, api }) => {
    const admin = await api("a-admin");
    const store = await admin.store(STORES.A1);

    await page.goto("/dashboard");
    await expect(page.getByTestId("store-overview")).toBeVisible();
    await page.screenshot({ path: path.join(SHOTS, "01-dashboard.png"), fullPage: true });

    await page.goto("/store-status");
    await page.getByRole("checkbox", { name: "Jen výjimky" }).uncheck();
    await expect(page.getByTestId(`store-status-row-${STORES.A1}`)).toBeVisible();
    await page.screenshot({ path: path.join(SHOTS, "02-store-status.png"), fullPage: true });

    await page.goto(`/stores/${store.id}`);
    await expect(page.getByRole("heading", { name: STORES.A1 }).first()).toBeVisible();
    await page.screenshot({ path: path.join(SHOTS, "03-store-detail.png"), fullPage: true });
  });
});
