/**
 * PERF-2D P0 — keyset stránkování audit logu a stránkovaný seznam kampaní.
 * Síťové aserce: audit stránka používá jen GET /api/audit/page (cursor), seznam kampaní je ohraničený.
 */
import type { Page, Request } from "@playwright/test";
import { test, expect, authFile } from "../support/fixtures";
import { STORES, uniq } from "../support/data";

function recordApi(page: Page): Request[] {
  const seen: Request[] = [];
  page.on("request", (r) => {
    if (new URL(r.url()).pathname.startsWith("/api/")) seen.push(r);
  });
  return seen;
}

async function firstRowId(page: Page, prefix: string): Promise<string> {
  const row = page.locator(`[data-testid^="${prefix}"]`).first();
  await expect(row).toBeVisible();
  return (await row.getAttribute("data-testid")) ?? "";
}

test.describe("P0 audit log (tenant admin)", () => {
  test.use({ storageState: authFile("a-admin") });

  test("keyset: Starší/Novější, bez offsetu a bez nestránkovaného GET /api/audit", async ({ page, api }) => {
    const admin = await api("a-admin");
    const store = await admin.store(STORES.A1);
    const prefix = uniq("E2E-AUD");
    for (let i = 0; i < 55; i++) {  // 55 × ESL_CREATED audit -> historie má vždy > 1 stránku (50)
      const res = await admin.raw("POST", "/api/esl", {
        hardware_id: `${prefix}-${String(i).padStart(2, "0")}`, store_id: store.id, adapter_type: "simulator",
      });
      expect(res.ok()).toBe(true);
    }
    const requests = recordApi(page);

    await page.goto("/audit");
    await expect(page.getByTestId("audit-page-index")).toHaveText("Stránka 1");
    await expect(page.getByRole("button", { name: "Novější záznamy" })).toBeDisabled();
    const firstOnPage1 = await firstRowId(page, "audit-row-");
    await expect(page.locator('[data-testid^="audit-row-"]')).toHaveCount(50);

    await page.getByRole("button", { name: "Starší záznamy" }).click();
    await expect(page.getByTestId("audit-page-index")).toHaveText("Stránka 2");
    await expect(page.getByTestId(firstOnPage1)).toHaveCount(0);  // jiná (starší) stránka

    await page.getByRole("button", { name: "Novější záznamy" }).click();
    await expect(page.getByTestId("audit-page-index")).toHaveText("Stránka 1");
    expect(await firstRowId(page, "audit-row-")).toBe(firstOnPage1);

    // změna filtru vrací na první stránku
    await page.getByRole("button", { name: "Starší záznamy" }).click();
    await expect(page.getByTestId("audit-page-index")).toHaveText("Stránka 2");
    await page.getByLabel("Filtr akce").selectOption("LOGIN");
    await expect(page.getByTestId("audit-page-index")).toHaveText("Stránka 1");

    const urls = requests.map((r) => new URL(r.url()));
    const pages = urls.filter((u) => u.pathname === "/api/audit/page");
    expect(pages.length).toBeGreaterThan(0);
    expect(urls.filter((u) => u.pathname === "/api/audit")).toHaveLength(0);
    expect(pages.every((u) => u.searchParams.get("limit") === "50" && !u.searchParams.has("offset"))).toBe(true);
    expect(pages.some((u) => u.searchParams.has("cursor"))).toBe(true);
  });
});

test.describe("P0 audit log (store manager A1)", () => {
  test("cursor stránky jen v rozsahu vlastní prodejny", async ({ api }) => {
    const admin = await api("a-admin");
    for (const name of [STORES.A1, STORES.A2]) {  // audit řádky v A1 (viditelné) i A2 (mimo scope)
      const store = await admin.store(name);
      const res = await admin.raw("POST", "/api/esl", {
        hardware_id: uniq("E2E-AUDM"), store_id: store.id, adapter_type: "simulator",
      });
      expect(res.ok()).toBe(true);
    }
    const manager = await api("a1-manager");
    const a1 = await manager.store(STORES.A1);
    let cursor: string | null = null;
    let seen = 0;
    for (let i = 0; i < 5; i++) {
      const qs: string = cursor ? `&cursor=${encodeURIComponent(cursor)}` : "";
      const body: { items: { store_id: string | null }[]; next_cursor: string | null } = await manager.get(
        `/api/audit/page?limit=20${qs}`,
      );
      expect(body.items.every((r) => r.store_id === a1.id)).toBe(true);
      seen += body.items.length;
      cursor = body.next_cursor;
      if (!cursor) break;
    }
    expect(seen).toBeGreaterThan(0);
  });
});

test.describe("P0 kampaně — stránkování", () => {
  test.use({ storageState: authFile("a-admin") });

  test("51 draftů: 50 na stránce, Další/Předchozí, filtr vrací na první stránku", async ({ page, api }) => {
    const admin = await api("a-admin");
    const prefix = uniq("E2E-CPG");
    const starts = new Date(Date.now() + 7 * 86_400_000).toISOString();
    const ends = new Date(Date.now() + 9 * 86_400_000).toISOString();
    for (let i = 0; i < 51; i++) {
      const res = await admin.raw("POST", "/api/promotions/campaigns", {
        name: `${prefix} ${String(i).padStart(2, "0")}`, starts_at: starts, ends_at: ends,
      });
      expect(res.ok()).toBe(true);
    }
    const requests = recordApi(page);

    await page.goto("/campaigns");
    const search = page.getByPlaceholder("Hledat podle názvu…");
    await search.fill(prefix);
    await expect(page.getByTestId("campaigns-page-range")).toHaveText("1–50");
    await expect(page.locator('[data-testid^="campaign-row-"]')).toHaveCount(50);
    await expect(page.getByRole("button", { name: "Předchozí stránka" })).toBeDisabled();

    await page.getByRole("button", { name: "Další stránka" }).click();
    await expect(page.getByTestId("campaigns-page-range")).toHaveText("51–51");
    await expect(page.locator('[data-testid^="campaign-row-"]')).toHaveCount(1);
    await expect(page.getByRole("button", { name: "Další stránka" })).toBeDisabled();

    await search.fill(`${prefix} 0`);  // změna filtru -> první stránka (00–09)
    await expect(page.getByTestId("campaigns-page-range")).toHaveText("1–10");
    await expect(page.getByRole("button", { name: "Předchozí stránka" })).toBeDisabled();

    const lists = requests.map((r) => new URL(r.url())).filter((u) => u.pathname === "/api/promotions/campaigns");
    expect(lists.length).toBeGreaterThan(0);
    expect(lists.every((u) => u.searchParams.get("limit") === "51")).toBe(true);
  });
});
