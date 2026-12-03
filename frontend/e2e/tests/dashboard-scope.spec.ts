/**
 * 8A-2B-9B P0 — dashboard podle rozsahu uživatele: pohled PRODEJNY (1 prodejna), OBLASTI (2+), SÍTĚ (celý tenant),
 * prázdný stav (žádná prodejna) a „zobrazit jako prodejna“ pro správce. Mód určuje backend z existujícího store
 * scope; UI jen vykreslí odpovídající pohled. Snímky pro report: /artifacts/screenshots (e2e-artifacts/screenshots).
 */
import path from "node:path";
import { test, expect, authFile } from "../support/fixtures";
import { STORES } from "../support/data";
import { ARTIFACTS_DIR } from "../support/env";

const SHOTS = path.join(ARTIFACTS_DIR, "screenshots");

interface Overview {
  mode: string;
  scope: { store_count: number; stores: { id: string; name: string }[] | null; viewing_as: string | null };
  stores: { total: number };
  groups: { key: string; label: string; stores: { total: number } }[];
  esl_total: number;
}

test.describe("pohled prodejny (store manager, 1 prodejna)", () => {
  test.use({ storageState: authFile("a1-manager") });

  test("@smoke dashboard ukazuje jen vlastní prodejnu, bez sítě a bez seznamu prodejen", async ({ page, api }) => {
    const manager = await api("a1-manager");
    const overview = await manager.get<Overview>("/api/dashboard/overview?group_by=region");
    expect(overview.mode).toBe("STORE");
    expect(overview.scope.stores?.map((s) => s.name)).toEqual([STORES.A1]);
    expect(overview.groups.map((g) => g.stores.total)).toEqual([1]);          // jen jeho prodejna, žádné cizí počty

    await page.goto("/dashboard");
    await expect(page.getByTestId("dashboard-store")).toBeVisible();
    await expect(page.getByTestId("dashboard-store-name")).toHaveText(STORES.A1);
    await expect(page.getByTestId("kpi-cards")).toBeVisible();
    await expect(page.getByTestId("store-waiting")).toBeVisible();
    await expect(page.getByTestId("store-gateways")).toBeVisible();
    await expect(page.getByTestId("open-events")).toBeVisible();
    await expect(page.getByTestId("store-overview")).toHaveCount(0);           // žádný přehled sítě
    await expect(page.getByTestId("view-as-store")).toHaveCount(0);
    await expect(page.getByRole("link", { name: "Stav prodejen" })).toHaveCount(0);
    await page.screenshot({ path: path.join(SHOTS, "11-dashboard-store.png"), fullPage: true });

    // „Zobrazit jako“ je jen pro správce: API 403, UI parametr ignoruje (zůstává vlastní prodejna).
    const other = await (await api("a-admin")).store(STORES.A2);
    expect((await manager.raw("GET", `/api/dashboard/overview?as_store=${other.id}`)).status()).toBe(403);
    await page.goto(`/dashboard?as_store=${other.id}`);
    await expect(page.getByTestId("dashboard-store-name")).toHaveText(STORES.A1);
  });
});

test.describe("pohled oblasti (store manager, 2 prodejny)", () => {
  test.use({ storageState: authFile("a-area") });

  test("@smoke součty za oblast a vlastní prodejny s proklikem na detail", async ({ page, api }) => {
    const area = await api("a-area");
    const overview = await area.get<Overview>("/api/dashboard/overview");
    expect(overview.mode).toBe("AREA");
    expect(overview.scope.stores?.map((s) => s.name).sort()).toEqual([STORES.A1, STORES.A2]);

    await page.goto("/dashboard");
    await expect(page.getByTestId("dashboard-area")).toBeVisible();
    await expect(page.getByTestId("area-total")).toContainText("2");
    await expect(page.getByTestId(`area-stores-row-${STORES.A1}`)).toBeVisible();
    await expect(page.getByTestId(`area-stores-row-${STORES.A2}`)).toBeVisible();
    await expect(page.getByTestId(/^area-stores-row-/)).toHaveCount(2);
    await expect(page.getByTestId("store-overview")).toHaveCount(0);
    await expect(page.getByRole("link", { name: "Stav prodejen" })).toBeVisible();
    await page.screenshot({ path: path.join(SHOTS, "12-dashboard-area.png"), fullPage: true });

    await page.getByTestId(`area-stores-row-${STORES.A2}`).getByRole("link", { name: STORES.A2 }).click();
    await expect(page).toHaveURL(/\/stores\/[0-9a-f-]{36}$/);
    await expect(page.getByRole("heading", { name: STORES.A2 }).first()).toBeVisible();
  });
});

test.describe("prázdný stav (uživatel bez prodejny)", () => {
  test.use({ storageState: authFile("a-nostore") });

  test("srozumitelná hláška místo chyby", async ({ page, api }) => {
    const overview = await (await api("a-nostore")).get<Overview>("/api/dashboard/overview?group_by=region");
    expect([overview.mode, overview.stores.total, overview.esl_total, overview.groups.length]).toEqual(["EMPTY", 0, 0, 0]);
    await page.goto("/dashboard");
    await expect(page.getByTestId("dashboard-empty")).toContainText("Nemáte přiřazenou žádnou prodejnu");
    await expect(page.getByText("Nepodařilo se načíst přehled.")).toHaveCount(0);
    await expect(page.getByRole("link", { name: "Stav prodejen" })).toHaveCount(0);
    await page.screenshot({ path: path.join(SHOTS, "14-dashboard-empty.png"), fullPage: true });
  });
});

test.describe("pohled sítě (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("@smoke blok sítě, seskupení Region / Město / Vše a proklik region -> prodejny", async ({ page, api }) => {
    const admin = await api("a-admin");
    const overview = await admin.get<Overview>("/api/dashboard/overview?group_by=region");
    expect(overview.mode).toBe("NETWORK");
    expect(overview.scope.stores).toBeNull();
    expect(overview.groups.reduce((sum, g) => sum + g.stores.total, 0)).toBe(overview.stores.total);

    await page.goto("/dashboard");
    await expect(page.getByTestId("dashboard-network")).toBeVisible();
    await expect(page.getByTestId("store-overview")).toBeVisible();
    await expect(page.getByTestId("group-by-region")).toHaveAttribute("aria-pressed", "true");
    await expect(page.getByRole("checkbox", { name: "Jen výjimky" })).toBeChecked();      // výchozí zapnuto
    await page.getByRole("checkbox", { name: "Jen výjimky" }).uncheck();
    await expect(page.getByTestId("network-group-Středočeský kraj")).toBeVisible();
    await expect(page.getByTestId("network-group-Hlavní město Praha")).toBeVisible();
    await expect(page.getByTestId("network-group-Jihomoravský kraj")).toHaveCount(0);       // region tenantu B
    await page.screenshot({ path: path.join(SHOTS, "13-dashboard-network.png"), fullPage: true });

    await page.getByTestId("group-by-city").click();
    await expect(page.getByTestId("network-group-Kladno")).toBeVisible();
    await expect(page.getByTestId("network-group-Praha")).toBeVisible();
    await page.getByTestId("group-by-none").click();
    await expect(page.getByTestId(`network-stores-row-${STORES.A1}`)).toBeVisible();
    await expect(page.getByTestId(`network-stores-row-${STORES.B1}`)).toHaveCount(0);

    // region -> prodejny regionu -> detail prodejny -> ESL prodejny
    await page.getByTestId("group-by-region").click();
    await page.getByTestId("network-group-Středočeský kraj").getByRole("link").click();
    await expect(page).toHaveURL(/\/store-status\?/);
    await expect(page.getByTestId("store-status-group")).toContainText("Středočeský kraj");
    await expect(page.getByTestId(`store-status-row-${STORES.A1}`)).toBeVisible();
    await expect(page.getByTestId(`store-status-row-${STORES.A2}`)).toHaveCount(0);
    await page.getByTestId(`store-status-row-${STORES.A1}`).getByRole("link", { name: STORES.A1 }).click();
    await expect(page).toHaveURL(/\/stores\/[0-9a-f-]{36}$/);
  });

  test("zobrazit jako prodejna: jen čtení, banner, návrat na síť; cizí tenant 404", async ({ page, api }) => {
    const admin = await api("a-admin");
    const store = await admin.store(STORES.A2);
    const asStore = await admin.get<Overview>(`/api/dashboard/overview?as_store=${store.id}`);
    expect([asStore.mode, asStore.scope.viewing_as, asStore.stores.total]).toEqual(["STORE", store.id, 1]);
    const foreign = await (await api("b-admin")).raw("GET", `/api/dashboard/overview?as_store=${store.id}`);
    expect(foreign.status()).toBe(404);

    await page.goto("/dashboard");
    await page.getByTestId("view-as-store").selectOption({ label: STORES.A2 });
    await expect(page).toHaveURL(new RegExp(`as_store=${store.id}`));
    await expect(page.getByTestId("view-as-banner")).toContainText(STORES.A2);
    await expect(page.getByTestId("dashboard-store-name")).toHaveText(STORES.A2);
    await expect(page.getByTestId("store-overview")).toHaveCount(0);
    await page.screenshot({ path: path.join(SHOTS, "15-dashboard-view-as-store.png"), fullPage: true });

    await page.getByRole("link", { name: "Zpět na celou síť" }).click();
    await expect(page.getByTestId("dashboard-network")).toBeVisible();
    await expect(page.getByTestId("view-as-banner")).toHaveCount(0);
  });
});
