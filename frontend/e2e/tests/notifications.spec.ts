/**
 * E2E-2 P0 Notifications — dva souběžné browser contexty (a1-manager, a2-manager) + admin.
 *
 * Incident: simulátor (SEC-SIM-1 endpoint) nastaví trvalé selhání aktualizací zařízení v A1
 * a skutečná změna základní ceny produktu (propagace na ESL) selže -> UPDATE_FAILED (CRITICAL).
 * Proč cenová změna a `always=true`: RECOVERY-2 incident automaticky vyřeší readback, který
 * potvrdí desired == actual (update se stejnou cenou by polling hned "opravil") a jednorázové
 * selhání by vyřešil automatický retry (+5 s). Jen skutečný nedoručený obsah je deterministicky
 * otevřený incident. Trvalé selhání vyčerpá retry (5 s + 10 s) -> NOTIFY-2 přidá k témuž
 * incidentu jednu ESCALATION notifikaci; polling může navíc založit samostatný PRICE_MISMATCH.
 * Delty read/unread se proto počítají per event a měří až po ustálení.
 */
import { Page } from "@playwright/test";
import { test, expect, roleContext, POLL } from "../support/fixtures";
import { DEVICES, PRODUCTS } from "../support/data";
import { Api } from "../support/api";

const SETTLE = { ...POLL, timeout: 60_000 };

/** Počet notifikací uživatele k (případnému) otevřenému PRICE_MISMATCH tohoto zařízení. */
async function mismatchNotifications(client: Api, deviceId: string): Promise<number> {
  const mismatch = await client.openEventFor(deviceId, "PRICE_MISMATCH");
  return mismatch ? (await client.notificationsForEvent(mismatch.id)).length : 0;
}

async function expectBell(page: Page, count: number): Promise<void> {
  await page.reload();
  await expect(page.getByTestId("notification-unread-count")).toHaveAttribute("data-unread", String(count));
  await expect(page.getByRole("button", { name: `Notifikace, nepřečtené: ${count}` })).toBeVisible();
}

test("A1 incident: A1 +1 / A2 +0, mark read nevyřeší incident, admin resolve nemění read-state", async ({ browser, api }) => {
  const admin = await api("a-admin");
  const m1 = await api("a1-manager");
  const m2 = await api("a2-manager");
  const device = await m1.device(DEVICES.A1_NOTIF);
  expect(device.sync_status).toBe("IN_SYNC");

  // SMTP vypnuté: e-mailový kanál serveru je off (žádné odchozí e-maily z E2E).
  const prefs = await m1.get<{ email_server_enabled: boolean }>("/api/notifications/preferences");
  expect(prefs.email_server_enabled).toBe(false);

  const a1 = await roleContext(browser, "a1-manager");
  const a2 = await roleContext(browser, "a2-manager");
  const adminCtx = await roleContext(browser, "a-admin");
  try {
    const c1 = await m1.unreadCount();
    const c2 = await m2.unreadCount();
    await a1.page.goto("/notifications");
    await a2.page.goto("/notifications");
    await expectBell(a1.page, c1);
    await expectBell(a2.page, c2);

    // --- incident v A1 (simulator control + skutečná změna ceny propagovaná na ESL)
    // 8A-2B-6: opakuje se jen DOČASNÉ odmítnutí (INCIDENT -> retry -> ESCALATION). Trvalé odmítnutí
    // (always) je konečné hned po prvním odeslání a eskalace by přišla současně s incidentem.
    await m1.simulateUpdateFailure(device.id, { count: 99 });
    const product = await m1.product(PRODUCTS.NOTIF.name);
    await m1.post(`/api/products/${product.id}/price`, { new_price: 15.9, currency: "CZK", source: "MANUAL" });
    expect((await m1.deviceById(device.id)).sync_status).toBe("OUT_OF_SYNC");
    const event = await m1.openEventFor(device.id, "UPDATE_FAILED");
    expect(event, "UPDATE_FAILED incident pro A1 zařízení").toBeTruthy();
    const eventId = event!.id;

    // Po synchronním selhání: A1 +1 za incident (případný PRICE_MISMATCH z pollingu je jiný event), A2 +0.
    const incidents = await m1.notificationsForEvent(eventId);
    expect(incidents.map((n) => [n.kind, n.read_at])).toEqual([["INCIDENT", null]]);
    const incident = incidents[0];
    await expect.poll(async () => (await m1.unreadCount()) - (await mismatchNotifications(m1, device.id)), POLL).toBe(c1 + 1);
    expect(await m2.unreadCount()).toBe(c2);
    await a1.page.reload();
    await expect(a1.page.getByTestId("notification-unread-count")).toHaveAttribute("data-unread", /^[0-9]+$/);
    expect(Number(await a1.page.getByTestId("notification-unread-count").getAttribute("data-unread"))).toBeGreaterThanOrEqual(c1 + 1);
    await expect(a1.page.getByTestId(`notification-${incident.id}`)).toBeVisible();
    await expect(a1.page.getByTestId(`notification-${incident.id}`).getByTestId("incident-status")).toHaveText("Otevřený incident");

    // A2 incident nevidí (UI ani API).
    await expectBell(a2.page, c2);
    expect(await m2.notificationsForEvent(eventId)).toEqual([]);
    expect((await m2.raw("POST", `/api/dashboard/events/${eventId}/resolve`)).ok()).toBe(false);
    await a2.page.getByRole("button", { name: "Všechny události" }).click();
    await expect(a2.page.getByText("Nic k zobrazení.").or(a2.page.getByTestId(/^event-/).first())).toBeVisible();
    await expect(a2.page.getByTestId(`event-${eventId}`)).toHaveCount(0);

    // --- ustálení: retry vyčerpány -> jedna ESCALATION notifikace k témuž incidentu
    await expect.poll(async () => (await admin.event(eventId))?.payload?.retry_exhausted, SETTLE).toBe(true);
    await expect
      .poll(async () => (await m1.notificationsForEvent(eventId)).map((n) => n.kind).sort(), SETTLE)
      .toEqual(["ESCALATION", "INCIDENT"]);
    // Ustálení pollingu: PRICE_MISMATCH (pokud vznikl) je založen, další notifikace už nepřibývají.
    await expect.poll(async () => (await admin.openEventFor(device.id, "PRICE_MISMATCH")) !== undefined, SETTLE).toBe(true);
    const settled = await m1.unreadCount();
    expect(settled).toBe(c1 + 2 + (await mismatchNotifications(m1, device.id)));
    expect(await m2.unreadCount()).toBe(c2);

    // --- A1 označí INCIDENT notifikaci jako přečtenou -> -1, incident stále otevřený
    await a1.page.reload();
    const row = a1.page.getByTestId(`notification-${incident.id}`);
    await row.getByRole("button", { name: "Označit jako přečtené" }).click();
    await expect(row.getByRole("button", { name: "Označit jako přečtené" })).toHaveCount(0);
    await expect(row.getByTestId("incident-status")).toHaveText("Otevřený incident");
    await expectBell(a1.page, settled - 1);
    expect(await m1.unreadCount()).toBe(settled - 1);
    expect((await admin.event(eventId))?.is_resolved).toBe(false);
    const readAt = (await m1.notificationsForEvent(eventId)).find((n) => n.id === incident.id)!.read_at;
    expect(readAt).not.toBeNull();

    // --- admin vyřeší incident (UI) -> resolved; read-state ostatních příjemců beze změny
    const adminBefore = await admin.notificationsForEvent(eventId);
    const adminUnreadBefore = await admin.unreadCount();
    await adminCtx.page.goto("/notifications");
    const adminIncident = adminBefore.find((n) => n.kind === "INCIDENT")!;
    await adminCtx.page
      .getByTestId(`notification-${adminIncident.id}`)
      .getByRole("button", { name: "Vyřešit incident" })
      .click();
    await expect(adminCtx.page.getByTestId(`notification-${adminIncident.id}`).getByTestId("incident-status")).toHaveText("Vyřešeno");
    await expect.poll(async () => (await admin.event(eventId))?.is_resolved, POLL).toBe(true);

    const m1After = await m1.notificationsForEvent(eventId);
    expect(m1After.find((n) => n.id === incident.id)!.read_at).toBe(readAt);
    expect(m1After.find((n) => n.kind === "ESCALATION")!.read_at).toBeNull();
    expect(await m1.unreadCount()).toBe(settled - 1);
    const adminAfter = await admin.notificationsForEvent(eventId);
    expect(adminAfter.map((n) => [n.id, n.read_at]).sort()).toEqual(adminBefore.map((n) => [n.id, n.read_at]).sort());
    expect(await admin.unreadCount()).toBe(adminUnreadBefore);
    expect(await m2.unreadCount()).toBe(c2);

    await a1.page.reload();
    await expect(a1.page.getByTestId(`notification-${incident.id}`).getByTestId("incident-status")).toHaveText("Vyřešeno");
    await expect(a1.page.getByTestId("notification-unread-count")).toHaveAttribute("data-unread", String(settled - 1));
  } finally {
    await m1.simulateUpdateRecovery(device.id).catch(() => undefined);
    await Promise.all([a1.context.close(), a2.context.close(), adminCtx.context.close()]);
  }
});
