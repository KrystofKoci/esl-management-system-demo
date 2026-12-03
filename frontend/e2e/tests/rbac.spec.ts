/**
 * E2E-2 P0 tenant / store isolation / RBAC + regrese UI RBAC fixů (E2E-2 bod 1).
 * Backend je jediná autorita — UI kontroly ověřují jen, že se nenabízí akce, kterou by API odmítlo.
 */
import { test, expect, authFile } from "../support/fixtures";
import { DEVICES, LOCATION_A1, PRODUCTS, STORES, TEMPLATES } from "../support/data";

test.describe("P0 tenant isolation", () => {
  test.use({ storageState: authFile("b-admin") });

  test("@smoke b-admin nevidí data tenantu A (UI i API na známé A ID -> 404)", async ({ page, api }) => {
    const aAdmin = await api("a-admin");
    const bAdmin = await api("b-admin");
    const aDevice = await aAdmin.device(DEVICES.A1_RBAC);
    const aStore = await aAdmin.store(STORES.A1);
    const aProduct = await aAdmin.product(PRODUCTS.RBAC1.name);

    await page.goto("/esl");
    await expect(page.getByTestId(`esl-row-${DEVICES.B1_ISO}`)).toBeVisible();
    await expect(page.getByTestId(/^esl-row-E2E-A/)).toHaveCount(0);

    await page.goto("/stores");
    await expect(page.getByRole("link", { name: `Detail prodejny ${STORES.B1}` })).toBeVisible();
    await expect(page.getByText(STORES.A1)).toHaveCount(0);
    await expect(page.getByText(STORES.A2)).toHaveCount(0);

    for (const path of [`/api/esl/${aDevice.id}`, `/api/esl/${aDevice.id}/timeline`, `/api/stores/${aStore.id}`, `/api/products/${aProduct.id}`]) {
      expect((await bAdmin.raw("GET", path)).status(), path).toBe(404);
    }
    expect((await bAdmin.raw("POST", `/api/esl/${aDevice.id}/update`)).status()).toBe(404);
    expect((await bAdmin.raw("POST", `/api/esl/${aDevice.id}/simulate-offline`)).status()).toBe(404);
    // Stav zařízení A se cizím pokusem nezměnil.
    expect((await aAdmin.deviceById(aDevice.id)).sync_status).toBe("IN_SYNC");
  });
});

test.describe("P0 store scope", () => {
  test.use({ storageState: authFile("a1-manager") });

  test("a1-manager vidí jen A1; mutace zařízení v A2 -> 404 (jako neexistující)", async ({ page, api }) => {
    const aAdmin = await api("a-admin");
    const manager = await api("a1-manager");
    const a2Device = await aAdmin.device(DEVICES.A2_RBAC);

    await page.goto("/esl");
    await expect(page.getByTestId(`esl-row-${DEVICES.A1_RBAC}`)).toBeVisible();
    await expect(page.getByTestId(`esl-row-${DEVICES.A2_RBAC}`)).toHaveCount(0);

    await page.goto("/stores");
    await expect(page.getByRole("link", { name: `Detail prodejny ${STORES.A1}` })).toBeVisible();
    await expect(page.getByRole("link", { name: `Detail prodejny ${STORES.A2}` })).toHaveCount(0);

    expect((await manager.raw("GET", `/api/esl/${a2Device.id}`)).ok()).toBe(false);
    // 8A-2B-12A: zařízení cizí prodejny se chová přesně jako neexistující (404) — odpověď neprozradí, že existuje.
    expect((await manager.raw("POST", `/api/esl/${a2Device.id}/update`)).status()).toBe(404);
    expect((await manager.raw("POST", `/api/esl/${a2Device.id}/identify`)).status()).toBe(404);
    expect((await aAdmin.deviceById(a2Device.id)).sync_status).toBe("IN_SYNC");
  });

  test("regrese: store/location detail je pro STORE_MANAGER jen ke čtení", async ({ page, api }) => {
    const manager = await api("a1-manager");
    const a1 = await manager.store(STORES.A1);

    await page.goto(`/stores/${a1.id}`);
    await expect(page.getByRole("heading", { name: STORES.A1 })).toBeVisible();
    const dept = page.getByTestId(`location-node-${LOCATION_A1.department}`);
    await expect(dept).toBeVisible();
    // Čtení funguje (rozbalení větve), zápisové ovládání chybí.
    await page.getByRole("button", { name: `Rozbalit Oddělení ${LOCATION_A1.department}` }).click();
    await expect(page.getByTestId(`location-node-${LOCATION_A1.aisle}`)).toBeVisible();
    await expect(page.getByRole("button", { name: /^\+ Přidat/ })).toHaveCount(0);
    await expect(page.getByRole("button", { name: /^(Smazat|Přejmenovat) / })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Upravit" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Smazat prodejnu" })).toHaveCount(0);

    const create = await manager.raw("POST", `/api/locations/stores/${a1.id}/departments?name=E2E-NOPE`);
    expect(create.status()).toBe(403);
  });

  test("regrese: /templates bez TEMPLATE_WRITE nenabízí zápis", async ({ page, api }) => {
    const manager = await api("a1-manager");
    await page.goto("/templates");
    await page.getByLabel("Šablona").selectOption({ label: TEMPLATES.BASIC });
    await expect(page.getByText("Náhled displeje 296×128px")).toBeVisible();
    await expect(page.getByText("úpravy vyžadují oprávnění template:write")).toBeVisible();
    await expect(page.getByRole("button", { name: "+ Nová šablona" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Publikovat" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Uložit koncept" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Odebrat" })).toHaveCount(0);

    const res = await manager.raw("POST", "/api/esl/templates", { name: "E2E-NOPE", display_width: 296, display_height: 128 });
    expect(res.status()).toBe(403);
  });
});

test.describe("P0 STORE_OPERATOR", () => {
  test.use({ storageState: authFile("a1-operator") });

  test("regrese: operator nemá změnu ceny (UI ani API)", async ({ page, api }) => {
    const operator = await api("a1-operator");
    const product = await operator.product(PRODUCTS.OPER.name);

    await page.goto("/products");
    await page.getByLabel("Hledat produkty").fill(PRODUCTS.OPER.name);
    await expect(page.getByRole("cell", { name: PRODUCTS.OPER.name, exact: true })).toBeVisible();
    await expect(page.getByRole("button", { name: /^Změnit cenu produktu/ })).toHaveCount(0);
    await expect(page.getByLabel(/^Nová cena pro/)).toHaveCount(0);

    const res = await operator.raw("POST", `/api/products/${product.id}/price`, { new_price: 1.0, currency: "CZK", source: "MANUAL" });
    expect(res.status()).toBe(403);
    expect((await operator.product(PRODUCTS.OPER.name)).base_price).toBe(PRODUCTS.OPER.price);
  });
});

test.describe("P0 READ_ONLY", () => {
  test.use({ storageState: authFile("a1-readonly") });

  test("a1-readonly nemá mutation UI a API mutace -> 403", async ({ page, api }) => {
    const readonly = await api("a1-readonly");
    const device = await readonly.device(DEVICES.A1_RBAC);
    const product = await readonly.product(PRODUCTS.RBAC1.name);
    const a1 = await readonly.store(STORES.A1);

    await page.goto("/esl");
    const row = page.getByTestId(`esl-row-${DEVICES.A1_RBAC}`);
    await expect(row).toBeVisible();
    await expect(row.getByRole("button", { name: "Update" })).toHaveCount(0);
    await expect(page.getByRole("link", { name: "Registrovat ESL" })).toHaveCount(0);

    await page.goto(`/esl/${device.id}`);
    await expect(page.getByRole("heading", { name: DEVICES.A1_RBAC })).toBeVisible();
    await expect(page.getByTestId("esl-sync-status")).toHaveText("IN_SYNC");
    for (const name of ["Aktualizovat displej", "Vynutit readback (refresh status)", "Identifikovat (blikat)", "Odpojit produkt", "Simulovat offline"]) {
      await expect(page.getByRole("button", { name })).toHaveCount(0);
    }

    await page.goto("/products");
    await page.getByLabel("Hledat produkty").fill(PRODUCTS.RBAC1.name);
    await expect(page.getByRole("cell", { name: PRODUCTS.RBAC1.name, exact: true })).toBeVisible();
    await expect(page.getByRole("button", { name: /^Změnit cenu produktu/ })).toHaveCount(0);

    await page.goto(`/stores/${a1.id}`);
    await expect(page.getByTestId(`location-node-${LOCATION_A1.department}`)).toBeVisible();
    await expect(page.getByRole("button", { name: /^\+ Přidat/ })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Upravit" })).toHaveCount(0);

    const attempts: [string, unknown?][] = [
      [`/api/esl/${device.id}/update`],
      [`/api/esl/${device.id}/simulate-offline`],
      [`/api/products/${product.id}/price`, { new_price: 1.0, currency: "CZK", source: "MANUAL" }],
      [`/api/locations/stores/${a1.id}/departments?name=E2E-NOPE`],
      ["/api/esl/templates", { name: "E2E-NOPE", display_width: 296, display_height: 128 }],
    ];
    for (const [path, data] of attempts) {
      expect((await readonly.raw("POST", path, data)).status(), path).toBe(403);
    }
    expect((await readonly.deviceById(device.id)).sync_status).toBe("IN_SYNC");
    expect((await readonly.product(PRODUCTS.RBAC1.name)).base_price).toBe(PRODUCTS.RBAC1.price);
  });
});

test.describe("P0 RBAC pozitivní kontrola (admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("admin má zápisové ovládání, které ostatní role nemají", async ({ page, api }) => {
    const admin = await api("a-admin");
    const a1 = await admin.store(STORES.A1);

    await page.goto("/products");
    await page.getByLabel("Hledat produkty").fill(PRODUCTS.OPER.name);
    await expect(page.getByRole("button", { name: `Změnit cenu produktu ${PRODUCTS.OPER.name}` })).toBeVisible();

    await page.goto(`/stores/${a1.id}`);
    await expect(page.getByRole("button", { name: "Upravit" })).toBeVisible();
    await expect(page.getByRole("button", { name: "+ Přidat oddělení" })).toBeVisible();

    await page.goto("/templates");
    await expect(page.getByRole("button", { name: "+ Nová šablona" })).toBeVisible();
  });
});
