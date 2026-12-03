/**
 * E2E-2 P0 ESL — registrace simulator zařízení, přiřazení (store A1 + lokace + produkt),
 * detail (store/produkt/lokace, cena, náhled simulátoru, IN_SYNC) a cenový update flow
 * s finálním IN_SYNC a shodou readbacku. Vše přes UI jako a1-manager (store-scoped role).
 */
import { test, expect, authFile, POLL } from "../support/fixtures";
import { DEVICES, LOCATION_A1, PRODUCTS, STORES, uniq } from "../support/data";

test.use({ storageState: authFile("a1-manager") });

test("@smoke registrace, přiřazení a detail simulator ESL", async ({ page, api }) => {
  const hardwareId = uniq("E2E-REG");
  const manager = await api("a1-manager");

  // --- registrace
  await page.goto("/esl/register");
  await page.getByLabel("Hardware ID").fill(hardwareId);
  await page.getByLabel("Prodejna").selectOption({ label: STORES.A1 });
  await expect(page.getByLabel("Adapter")).toHaveValue("simulator");
  await page.getByRole("button", { name: "Registrovat ESL" }).click();
  await expect(page.getByText(`${hardwareId} bylo úspěšně zaregistrováno`)).toBeVisible();

  // --- přiřazení: lokace A1 -> zařízení -> produkt
  await page.goto("/esl/assign");
  await page.getByLabel("Prodejna", { exact: true }).selectOption({ label: STORES.A1 });
  await page.getByLabel("Oddělení").selectOption({ label: LOCATION_A1.department });
  await page.getByLabel("Ulička").selectOption({ label: LOCATION_A1.aisle });
  await page.getByLabel("Regál").selectOption({ label: LOCATION_A1.shelf });
  await page.getByLabel("Pozice").selectOption({ label: LOCATION_A1.positions[0] });
  await page.getByRole("textbox", { name: "Hardware ID zařízení" }).fill(hardwareId);
  await page.getByRole("button", { name: "Najít", exact: true }).click();
  await expect(page.getByText(hardwareId, { exact: true })).toBeVisible();
  await page.getByRole("textbox", { name: "Hledat produkt" }).fill(PRODUCTS.ESL.name);
  await page.getByRole("button", { name: "Hledat", exact: true }).click();
  await page.getByRole("button", { name: new RegExp(`^${PRODUCTS.ESL.name} — `) }).click();
  await page.getByRole("button", { name: new RegExp(`^Přiřadit ${hardwareId} → ${PRODUCTS.ESL.name}`) }).click();
  await expect(page.getByText(`Hotovo — ${hardwareId} přiřazeno`)).toBeVisible();

  // --- detail
  const device = await manager.device(hardwareId);
  await page.goto("/esl");
  await page.getByTestId(`esl-row-${hardwareId}`).getByRole("link", { name: hardwareId }).click();
  await expect(page).toHaveURL(new RegExp(`/esl/${device.id}$`));
  await expect(page.getByRole("heading", { name: hardwareId })).toBeVisible();
  await expect(page.getByTestId("esl-store")).toHaveText(STORES.A1);
  await expect(page.getByTestId("esl-product")).toHaveText(PRODUCTS.ESL.name);
  await expect(page.getByTestId("esl-location")).toHaveText(
    `${LOCATION_A1.department} / ${LOCATION_A1.aisle} / ${LOCATION_A1.shelf} / ${LOCATION_A1.positions[0]}`,
  );
  const price = PRODUCTS.ESL.price.toFixed(2);
  await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
  await expect(page.getByTestId("esl-desired-price")).toHaveText(price);
  await expect(page.getByTestId("esl-actual-price")).toHaveText(price);
  await expect(page.getByTestId("sim-confirmed-price")).toHaveText(price);
  await expect(page.getByRole("img", { name: "ESL displej" })).toBeVisible();

  const sim = await manager.simulator(device.id);
  expect(sim.display?.confirmed_price).toBe(PRODUCTS.ESL.price);
  expect(sim.display?.confirmed_image_base64?.length ?? 0).toBeGreaterThan(100);
});

test("cenový update flow skončí IN_SYNC se shodným readbackem", async ({ page, api }) => {
  const manager = await api("a1-manager");
  const before = await manager.device(DEVICES.A1_PRICE);
  expect(before.sync_status).toBe("IN_SYNC");
  expect(before.actual_price).toBe(PRODUCTS.PRICE.price);
  const imageBefore = (await manager.simulator(before.id)).display?.confirmed_image_base64;
  const newPrice = 44.9;

  // Změna ceny přes UI (STORE_MANAGER má PRICE_WRITE) -> propagace na přiřazená ESL.
  await page.goto("/products");
  await page.getByLabel("Hledat produkty").fill(PRODUCTS.PRICE.name);
  await page.getByLabel(`Nová cena pro ${PRODUCTS.PRICE.name}`).fill(newPrice.toFixed(2));
  await page.getByRole("button", { name: `Změnit cenu produktu ${PRODUCTS.PRICE.name}` }).click();
  await expect(page.getByRole("cell", { name: `${newPrice.toFixed(2)} CZK`, exact: true })).toBeVisible();

  await expect
    .poll(async () => {
      const d = await manager.deviceById(before.id);
      return [d.sync_status, d.desired_price, d.actual_price];
    }, POLL)
    .toEqual(["IN_SYNC", newPrice, newPrice]);
  const sim = await manager.simulator(before.id);
  expect(sim.display?.confirmed_price).toBe(newPrice);
  expect(sim.display?.confirmed_image_base64).not.toBe(imageBefore);

  // UI detail + ruční "Aktualizovat displej" (idempotentní re-render) drží IN_SYNC a readback.
  await page.goto(`/esl/${before.id}`);
  await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
  await expect(page.getByTestId("esl-desired-price")).toHaveText(newPrice.toFixed(2));
  await expect(page.getByTestId("esl-actual-price")).toHaveText(newPrice.toFixed(2));
  await page.getByRole("button", { name: "Aktualizovat displej" }).click();
  await expect(page.getByRole("button", { name: "Aktualizovat displej" })).toBeEnabled();
  await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
  await expect(page.getByTestId("sim-confirmed-price")).toHaveText(newPrice.toFixed(2));
});
