/**
 * E2E-2 P0 Stores — admin na VLASTNÍ nové prodejně (unikátní suffix): create, edit,
 * Oddělení → Ulička → Regál → Pozice, dependency-invalid delete (409) a mazání zdola nahoru.
 */
import { Page } from "@playwright/test";
import { test, expect, authFile } from "../support/fixtures";
import { uniq } from "../support/data";

test.use({ storageState: authFile("a-admin") });

async function addChild(page: Page, accusative: string, level: string, name: string): Promise<void> {
  await page.getByRole("button", { name: `+ Přidat ${accusative}` }).click();
  await page.getByRole("textbox", { name: `Název nové položky (${level})` }).fill(name);
  await page.getByRole("button", { name: "Vytvořit", exact: true }).click();
  await expect(page.getByTestId(`location-node-${name}`)).toBeVisible();
}

async function deleteNode(page: Page, level: string, name: string): Promise<void> {
  await page.getByRole("button", { name: `Smazat ${level} ${name}` }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByRole("button", { name: "Ano, smazat" }).click();
  await expect(dialog).toBeHidden();
  await expect(page.getByTestId(`location-node-${name}`)).toHaveCount(0);
}

test("@smoke admin vytvoří a upraví prodejnu, postaví a zdola nahoru smaže lokace", async ({ page, api }) => {
  const suffix = uniq("S");
  const storeName = `E2E Store ${suffix}`;
  const dept = `Oddělení ${suffix}`;
  const aisle = `Ulička ${suffix}`;
  const shelf = `Regál ${suffix}`;
  const position = `Pozice ${suffix}`;

  // --- create
  await page.goto("/stores");
  await page.getByRole("button", { name: "Nová prodejna" }).click();
  await page.getByLabel("Název").fill(storeName);
  await page.getByLabel("Město").fill("Kladno");
  await page.getByLabel("PSČ").fill("27201");
  await page.getByRole("button", { name: "Vytvořit prodejnu" }).click();
  await expect(page).toHaveURL(/\/stores\/[0-9a-f-]{36}$/);
  await expect(page.getByRole("heading", { name: storeName })).toBeVisible();
  const storeId = page.url().split("/").pop()!;

  // --- edit
  await page.getByRole("button", { name: "Upravit" }).click();
  await page.getByLabel("Město").fill("Beroun");
  await page.getByRole("button", { name: "Uložit změny" }).click();
  await expect(page.getByRole("button", { name: "Upravit" })).toBeVisible();
  await expect(page.getByText("Beroun", { exact: true })).toBeVisible();
  const admin = await api("a-admin");
  expect((await admin.get<{ city: string }>(`/api/stores/${storeId}`)).city).toBe("Beroun");

  // --- Oddělení → Ulička → Regál → Pozice
  await addChild(page, "oddělení", "Oddělení", dept);
  await page.getByRole("button", { name: `Rozbalit Oddělení ${dept}` }).click();
  await addChild(page, "uličku", "Ulička", aisle);
  await page.getByRole("button", { name: `Rozbalit Ulička ${aisle}` }).click();
  await addChild(page, "regál", "Regál", shelf);
  await page.getByRole("button", { name: `Rozbalit Regál ${shelf}` }).click();
  await addChild(page, "pozici", "Pozice", position);

  // --- dependency-invalid delete: oddělení s uličkou -> 409, nic se nesmaže
  await page.getByRole("button", { name: `Smazat Oddělení ${dept}` }).click();
  let dialog = page.getByRole("dialog");
  await dialog.getByRole("button", { name: "Ano, smazat" }).click();
  await expect(dialog.getByRole("alert")).toContainText("obsahuje uličky");
  await dialog.getByRole("button", { name: "Zpět" }).click();
  await expect(page.getByTestId(`location-node-${dept}`)).toBeVisible();

  // --- prodejnu s lokacemi smazat nelze (409 se seznamem závislostí)
  await page.getByRole("button", { name: "Smazat prodejnu" }).click();
  dialog = page.getByRole("dialog");
  await dialog.getByRole("button", { name: "Ano, smazat prodejnu" }).click();
  await expect(dialog.getByRole("alert")).toContainText("Prodejnu nelze smazat");
  await dialog.getByRole("button", { name: "Zpět" }).click();
  expect((await admin.raw("GET", `/api/stores/${storeId}`)).status()).toBe(200);

  // --- mazání zdola nahoru
  await deleteNode(page, "Pozice", position);
  await deleteNode(page, "Regál", shelf);
  await deleteNode(page, "Ulička", aisle);
  await deleteNode(page, "Oddělení", dept);
  await expect(page.getByText("Zatím žádná oddělení.")).toBeVisible();

  // --- prázdnou prodejnu už smazat lze
  await page.getByRole("button", { name: "Smazat prodejnu" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Ano, smazat prodejnu" }).click();
  await expect(page).toHaveURL(/\/stores$/);
  await expect(page.getByRole("link", { name: `Detail prodejny ${storeName}` })).toHaveCount(0);
  expect((await admin.raw("GET", `/api/stores/${storeId}`)).status()).toBe(404);
});
