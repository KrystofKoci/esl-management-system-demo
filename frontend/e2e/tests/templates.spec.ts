/**
 * E2E-2 P0 Templates — vytvoření šablony, koncept + publikace verze, náhled; AUTO render
 * zařízení používá BASIC (PROMO během kampaně ověřuje campaigns.spec.ts); FIXED přiřazení
 * šablony změní render. Zařízení nemá v UI výběr šablony, FIXED se proto nastaví
 * skutečným assign API (POST /api/esl/{id}/assign s template_id) — stejný endpoint jako UI.
 */
import { Page } from "@playwright/test";
import { test, expect, authFile, POLL } from "../support/fixtures";
import { DEVICES, PRODUCTS, TEMPLATES, uniq } from "../support/data";

test.use({ storageState: authFile("a-admin") });

async function clickAndAcceptAlert(page: Page, button: string, message: string): Promise<void> {
  const dialog = page.waitForEvent("dialog");
  await page.getByRole("button", { name: button }).click();
  const d = await dialog;
  expect(d.message()).toBe(message);
  await d.accept();
}

test("šablona: vytvoření, verze, publikace, náhled; AUTO=BASIC a FIXED změní render", async ({ page, api }) => {
  const admin = await api("a-admin");
  const name = `E2E Šablona ${uniq("T")}`;

  // --- vytvoření + koncept + publikace přes UI
  await page.goto("/templates");
  await page.getByLabel("Název nové šablony").fill(name);
  await page.getByRole("button", { name: "+ Nová šablona" }).click();
  await expect(page.getByLabel("Šablona")).toHaveValue(/[0-9a-f-]{36}/);
  await expect(page.getByRole("heading", { name: "Prvky (0)" })).toBeVisible();

  await page.getByRole("button", { name: "+ Vlastní text" }).click();
  await page.getByRole("button", { name: "+ Cena", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Prvky (2)" })).toBeVisible();
  await clickAndAcceptAlert(page, "Uložit koncept", "Verze uložena jako koncept");
  await clickAndAcceptAlert(page, "Publikovat", "Šablona publikována");

  const list = await admin.get<{ id: string; name: string; role: string; is_active: boolean; has_published_version: boolean }[]>(
    "/api/esl/templates/list",
  );
  const created = list.find((t) => t.name === name);
  expect(created).toMatchObject({ role: "CUSTOM", is_active: true, has_published_version: true });
  const detail = await admin.get<{ elements: { type: string }[] }>(`/api/esl/templates/${created!.id}`);
  expect(detail.elements.map((e) => e.type).sort()).toEqual(["PRICE", "TEXT"]);

  // --- náhled: po znovunačtení stránky výběr šablony vykreslí publikované prvky
  await page.reload();
  await page.getByLabel("Šablona").selectOption({ label: name });
  await expect(page.getByText("Náhled displeje 296×128px")).toBeVisible();
  await expect(page.getByRole("heading", { name: "Prvky (2)" })).toBeVisible();
  // PRICE je na plátně náhledu i v seznamu prvků.
  await expect(page.getByText("PRICE", { exact: true })).toHaveCount(2);
  await expect(page.getByRole("list").getByText("TEXT", { exact: true })).toBeVisible();

  // --- AUTO: zařízení bez přiřazené šablony renderuje BASIC
  const device = await admin.device(DEVICES.A1_TPL);
  expect(device).toMatchObject({ template_mode: "AUTO", render_template_role: "BASIC", render_template_name: TEMPLATES.BASIC, sync_status: "IN_SYNC" });
  const imageBefore = (await admin.simulator(device.id)).display?.confirmed_image_base64;
  expect(imageBefore).toBeTruthy();

  await page.goto(`/esl/${device.id}`);
  await expect(page.getByTestId("esl-template-mode")).toHaveText("AUTO");
  await expect(page.getByTestId("esl-render-template")).toContainText(`${TEMPLATES.BASIC} v`);
  await expect(page.getByTestId("esl-render-template")).toContainText("(BASIC)");

  // --- FIXED: přiřazení nové šablony -> nový render touto šablonou, IN_SYNC, jiný obraz
  const product = await admin.product(PRODUCTS.TPL.name);
  await admin.post(`/api/esl/${device.id}/assign`, { product_id: product.id, template_id: created!.id });
  await expect
    .poll(async () => {
      const d = await admin.deviceById(device.id);
      return [d.template_mode, d.render_template_name, d.render_template_role, d.sync_status];
    }, POLL)
    .toEqual(["FIXED", name, "CUSTOM", "IN_SYNC"]);
  const imageAfter = (await admin.simulator(device.id)).display?.confirmed_image_base64;
  expect(imageAfter).toBeTruthy();
  expect(imageAfter).not.toBe(imageBefore);

  await page.reload();
  await expect(page.getByTestId("esl-template-mode")).toHaveText("FIXED");
  await expect(page.getByTestId("esl-render-template")).toContainText(`${name} v`);
  await expect(page.getByTestId("esl-render-template")).toContainText("(CUSTOM)");
  await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
  await expect(page.getByRole("img", { name: "ESL displej" })).toHaveAttribute("src", `data:image/png;base64,${imageAfter}`);
});
