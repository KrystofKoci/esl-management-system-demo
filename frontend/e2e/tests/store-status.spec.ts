/**
 * 8A-2B-9 P0 — management by exception: blok prodejen na dashboardu a výjimkový seznam prodejen.
 * Čísla pocházejí z persisted souhrnu (přepočet v E2E každých 5 s), proto testy čekají na stav přes API
 * (expect.poll), ne pevnou prodlevou. Vlastní prodejna s unikátním názvem — ostatní testy neovlivní.
 */
import { test, expect, authFile } from "../support/fixtures";
import { STORES, uniq } from "../support/data";

interface SummaryItem {
  store_id: string;
  store_name: string;
  store_health: string;
  is_exception: boolean;
}

interface SummaryPage {
  items: SummaryItem[];
  total: number;
  stale: boolean;
}

interface Overview {
  stores: { total: number; healthy: number; degraded: number; offline: number; unknown: number; exceptions: number };
  stale: boolean;
}

test.describe("P0 Stav prodejen (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("@smoke dashboard ukazuje blok prodejen ze souhrnu a vede na seznam prodejen", async ({ page, api }) => {
    const admin = await api("a-admin");
    // Souhrn obou seed prodejen je spočítaný a čerstvý.
    await expect
      .poll(async () => {
        const o = await admin.get<Overview>("/api/dashboard/overview");
        return o.stores.total >= 2 && !o.stale;
      }, { timeout: 60_000 })
      .toBe(true);

    const apiCalls: string[] = [];
    page.on("request", (r) => {
      const url = new URL(r.url());
      if (url.pathname.startsWith("/api/")) apiCalls.push(url.pathname);
    });

    await page.goto("/dashboard");
    const block = page.getByTestId("store-overview");
    await expect(block).toBeVisible();
    const overview = await admin.get<Overview>("/api/dashboard/overview");
    const { total, healthy, degraded, offline, unknown } = overview.stores;
    expect(healthy + degraded + offline + unknown).toBe(total);
    await expect(page.getByTestId("store-overview-total")).toHaveText(new RegExp(`^${total}\\s*prodejen$`));
    await expect(page.getByTestId("store-overview-healthy")).toContainText("v pořádku");
    await expect(page.getByTestId("store-overview-degraded")).toContainText("degradované");
    await expect(page.getByTestId("store-overview-offline")).toContainText("offline");
    // Stáří souhrnu je vidět a souhrn není označen jako neaktuální.
    const freshness = page.getByTestId("summary-freshness");
    await expect(freshness).toContainText("aktualizováno před");
    await expect(freshness).toHaveAttribute("data-stale", "false");
    // Dosavadní KPI karty zůstávají.
    await expect(page.getByText("Celkem ESL")).toBeVisible();
    await expect(page.getByText("Čekající aktualizace")).toBeVisible();
    // Dashboard čte přehled ze souhrnu — žádný seznam zařízení ani dřívější živý COUNT.
    expect(apiCalls).toContain("/api/dashboard/overview");
    expect(apiCalls.filter((path) => path.startsWith("/api/esl") || path === "/api/dashboard/summary")).toEqual([]);

    // Kliknutí na počet prodejen -> seznam všech prodejen tenantu (cizí tenant v něm není).
    await page.getByTestId("store-overview-total").click();
    await expect(page).toHaveURL(/\/store-status\?all=1$/);
    await expect(page.getByLabel("Jen výjimky")).not.toBeChecked();
    await expect(page.getByTestId(`store-status-row-${STORES.A1}`)).toBeVisible();
    await expect(page.getByTestId(`store-status-row-${STORES.A2}`)).toBeVisible();
    await expect(page.getByTestId(`store-status-row-${STORES.B1}`)).toHaveCount(0);
    await expect(page.getByTestId("store-status-range")).toHaveText(new RegExp(` z ${total}$`));

    // Store manager má v souhrnu jen svou prodejnu (stejný endpoint, jiný scope).
    const manager = await api("a1-manager");
    const scoped = await manager.get<SummaryPage>("/api/stores/summary?limit=200");
    expect(scoped.items.map((item) => item.store_name)).toEqual([STORES.A1]);
    expect((await manager.get<Overview>("/api/dashboard/overview")).stores.total).toBe(1);
  });

  test("seznam prodejen: Jen výjimky skryje prodejnu bez problému, filtry ji najdou a detail ukáže souhrn", async ({ page, api }) => {
    const admin = await api("a-admin");
    const name = `E2E Status ${uniq("ST")}`;
    const created = await admin.post<{ id: string }>("/api/stores", { name, city: "Kladno", postal_code: "27201" });
    try {
      // Nová prodejna se v souhrnu objeví po dalším přepočtu: bez gateway = neznámý stav, žádná výjimka.
      await expect
        .poll(async () => {
          const listing = await admin.get<SummaryPage>("/api/stores/summary?limit=200");
          return listing.items.find((item) => item.store_id === created.id)?.store_health ?? null;
        }, { timeout: 60_000 })
        .toBe("UNKNOWN");

      await page.goto("/store-status");
      const toggle = page.getByLabel("Jen výjimky");
      const row = page.getByTestId(`store-status-row-${name}`);
      await expect(toggle).toBeChecked();
      await expect(page.getByTestId("store-status-table")).toBeVisible();
      // Výchozí pohled = jen prodejny vyžadující pozornost: nová prodejna v něm není.
      const exceptions = await admin.get<SummaryPage>("/api/stores/summary?exceptions_only=true&limit=200");
      expect(exceptions.items.some((item) => item.store_id === created.id)).toBe(false);
      await expect(page.getByTestId("store-status-range")).toHaveText(new RegExp(` z ${exceptions.total}$`));
      await expect(row).toHaveCount(0);

      // Vypnutí přepínače ukáže všechny prodejny, nová je označená jako bez výjimky.
      await toggle.uncheck();
      await expect(row).toBeVisible();
      await expect(row).toHaveAttribute("data-exception", "false");
      await expect(row).toContainText("Neznámý stav");
      await expect(page.getByTestId(`store-status-row-${STORES.A1}`)).toBeVisible();

      // Filtr stavu běží v API: "Neznámý stav" prodejnu nechá, "Offline" i "Se selháním" ji skryjí.
      const health = page.getByLabel("Filtr stavu prodejny");
      await health.selectOption("UNKNOWN");
      const unknown = await admin.get<SummaryPage>("/api/stores/summary?health=UNKNOWN&limit=200");
      await expect(page.getByTestId("store-status-range")).toHaveText(new RegExp(` z ${unknown.total}$`));
      await expect(row).toBeVisible();
      await health.selectOption("OFFLINE");
      await expect(row).toHaveCount(0);
      await health.selectOption("");
      await expect(row).toBeVisible();
      await page.getByLabel("Se selháním").check();
      await expect(row).toHaveCount(0);
      await page.getByLabel("Se selháním").uncheck();

      // Detail prodejny: provozní souhrn a odkaz čítače na seznam ESL filtrovaný prodejnou.
      await row.getByRole("link", { name }).click();
      await expect(page).toHaveURL(new RegExp(`/stores/${created.id}$`));
      const summary = page.getByTestId("store-summary");
      await expect(summary).toBeVisible();
      await expect(summary).toContainText("Prodejna nemá žádnou gateway.");
      await expect(summary).toContainText("Žádné otevřené incidenty.");
      await page.getByTestId("store-counter-ESL celkem").click();
      await expect(page).toHaveURL(new RegExp(`/esl\\?store_id=${created.id}$`));
      await expect(page.getByTestId("esl-page-range")).toHaveText("0–0 z 0");
    } finally {
      await admin.raw("DELETE", `/api/stores/${created.id}`);
    }
  });
});
