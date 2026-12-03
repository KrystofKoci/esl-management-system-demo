/**
 * 8A-2B-11B P0 — zákonné náležitosti cenovky: výjimky jsou vidět v pohledu sítě i prodejny a číslo vede na seznam
 * cenovek se stejným filtrem. Tenant B má náležitosti zapnuté a jeho produkt nemá údaje o balení (seed), takže
 * cenovka E2E-B1-ISO nese výjimku „chybí údaj pro jednotkovou cenu“. Tenant A je má vypnuté: žádná výjimka, žádný blok.
 */
import path from "node:path";
import { test, expect, authFile } from "../support/fixtures";
import { DEVICES, STORES } from "../support/data";
import { ARTIFACTS_DIR } from "../support/env";

const SHOTS = path.join(ARTIFACTS_DIR, "screenshots");

interface Overview {
  stale: boolean;
  counters: Record<string, number>;
  links: Record<string, { endpoint: string; params: Record<string, string> }>;
}
interface DevicePage { total: number; items: { hardware_id: string; price_compliance_issues: string[] }[] }

test.describe("výjimky zákonných náležitostí (tenant se zapnutými náležitostmi)", () => {
  test.use({ storageState: authFile("b-admin") });

  test("@smoke čítač výjimek v pohledu sítě i prodejny vede na seznam cenovek se stejným počtem", async ({ page, api }) => {
    const admin = await api("b-admin");
    await expect
      .poll(async () => {
        const o = await admin.get<Overview>("/api/dashboard/overview");
        return !o.stale && o.counters.device_unit_price_missing;
      }, { timeout: 60_000 })
      .toBe(1);
    const overview = await admin.get<Overview>("/api/dashboard/overview");
    expect(overview.counters.device_reference_missing).toBe(0);
    expect(overview.counters.device_produce_info_missing).toBe(0);
    expect(overview.links.device_unit_price_missing.params).toEqual({ compliance_issue: "UNIT_PRICE_MISSING" });
    const listed = await admin.get<DevicePage>("/api/esl?compliance_issue=UNIT_PRICE_MISSING");
    expect(listed.total).toBe(overview.counters.device_unit_price_missing);       // čítač = seznam
    expect(listed.items.map((d) => d.hardware_id)).toEqual([DEVICES.B1_ISO]);
    expect(listed.items[0].price_compliance_issues).toEqual(["UNIT_PRICE_MISSING"]);
    expect((await admin.get<DevicePage>("/api/esl?compliance_issue=REFERENCE_MISSING")).total).toBe(0);
    expect((await admin.raw("GET", "/api/esl?compliance_issue=NECO")).status()).toBe(422);

    // Pohled sítě: řádek výjimek náležitostí s číslem a proklikem na seznam cenovek.
    await page.goto("/dashboard");
    const line = page.getByTestId("compliance-issues").first();
    await expect(line).toBeVisible();
    const link = page.getByTestId("compliance-issue-UNIT_PRICE_MISSING").first();
    await expect(link).toContainText("1");
    await expect(link).toContainText("chybí údaj pro jednotkovou cenu");
    await expect(page.getByTestId("compliance-issue-REFERENCE_MISSING")).toHaveCount(0);   // nulový čítač se nevypisuje
    await page.screenshot({ path: path.join(SHOTS, "21-compliance-network.png"), fullPage: true });
    await link.click();
    await expect(page).toHaveURL(/compliance_issue=UNIT_PRICE_MISSING/);
    await expect(page.getByText("Cenovka: chybí údaj pro jednotkovou cenu")).toBeVisible();
    await expect(page.getByText(DEVICES.B1_ISO).first()).toBeVisible();

    // Pohled prodejny: stejné číslo v provozním souhrnu prodejny.
    const store = await admin.store(STORES.B1);
    await page.goto(`/stores/${store.id}`);
    const panel = page.getByTestId("store-summary");
    await expect(panel.getByTestId("compliance-issue-UNIT_PRICE_MISSING")).toContainText("1");
    await page.screenshot({ path: path.join(SHOTS, "22-compliance-store.png"), fullPage: true });
  });
});

test.describe("tenant s vypnutými náležitostmi", () => {
  test.use({ storageState: authFile("a-admin") });

  test("žádná výjimka a žádný blok náležitostí", async ({ page, api }) => {
    const admin = await api("a-admin");
    const overview = await admin.get<Overview>("/api/dashboard/overview");
    for (const counter of ["device_reference_missing", "device_unit_price_missing", "device_produce_info_missing"]) {
      expect(overview.counters[counter]).toBe(0);
    }
    expect((await admin.get<DevicePage>("/api/esl?compliance_issue=UNIT_PRICE_MISSING")).total).toBe(0);
    await page.goto("/dashboard");
    await expect(page.getByTestId("store-overview")).toBeVisible();
    await expect(page.getByTestId("compliance-issues")).toHaveCount(0);
  });
});
