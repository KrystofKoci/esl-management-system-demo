/**
 * E2E-2: společné fixtures.
 * - každý browser context (i ručně vytvořený přes `roleContext`) blokuje requesty mimo E2E proxy,
 * - `api(role)` = API klient přihlášený skutečným loginem (dispose po testu),
 * - storageState per role vytváří global-setup.ts (real /api/auth/login).
 */
import { Browser, BrowserContext, Page, expect as baseExpect, test as base } from "@playwright/test";
import path from "node:path";
import { Api, loginTokens } from "./api";
import { Role } from "./data";
import { AUTH_DIR, E2E_BASE_URL, E2E_HOST } from "./env";

export function authFile(role: Role): string {
  return path.join(AUTH_DIR, `${role}.json`);
}

// 8A-2B-12A: porušení Content-Security-Policy hlášená prohlížečem (konzole) ve VŠECH contextech testu. Jakékoli
// porušení = FAIL testu (automatická fixture `cspGuard` níže).
const cspViolations: string[] = [];
const CSP_MESSAGE = /Content Security Policy|Content-Security-Policy|violates the following/i;

async function guardContext(context: BrowserContext): Promise<void> {
  context.on("console", (message) => {
    if (CSP_MESSAGE.test(message.text())) cspViolations.push(`${message.page()?.url() ?? "?"}: ${message.text().slice(0, 400)}`);
  });
  context.on("weberror", (error) => {
    if (CSP_MESSAGE.test(error.error().message)) cspViolations.push(error.error().message.slice(0, 400));
  });
  await context.route(
    (url) => url.hostname !== E2E_HOST,
    (route) => route.abort("blockedbyclient"),
  );
}

/** Samostatný context pro danou roli (např. dva uživatelé souběžně v jednom testu). */
export async function roleContext(browser: Browser, role: Role): Promise<{ context: BrowserContext; page: Page }> {
  const context = await browser.newContext({
    baseURL: E2E_BASE_URL,
    ignoreHTTPSErrors: true,
    storageState: authFile(role),
    locale: "cs-CZ",
  });
  await guardContext(context);
  return { context, page: await context.newPage() };
}

/**
 * SEC-PROD-3: context s VLASTNÍ novou session (skutečný login přes API). Pro testy, které session
 * revokují (logout, změna hesla) — sdílené storageState sessions ostatních testů zůstanou platné.
 */
export async function freshSessionContext(
  browser: Browser, role: Role,
): Promise<{ context: BrowserContext; page: Page; refreshToken: string; accessToken: string }> {
  const tokens = await loginTokens(role);
  const context = await browser.newContext({
    baseURL: E2E_BASE_URL,
    ignoreHTTPSErrors: true,
    locale: "cs-CZ",
    storageState: {
      cookies: [],
      origins: [{ origin: E2E_BASE_URL, localStorage: [
        { name: "access_token", value: tokens.access_token },
        { name: "refresh_token", value: tokens.refresh_token },
      ] }],
    },
  });
  await guardContext(context);
  return { context, page: await context.newPage(), refreshToken: tokens.refresh_token, accessToken: tokens.access_token };
}

type Fixtures = {
  api: (role: Role) => Promise<Api>;
  cspGuard: void;
};

export const test = base.extend<Fixtures>({
  cspGuard: [async ({}, use) => {
    cspViolations.length = 0;
    await use();
    const found = [...cspViolations];
    cspViolations.length = 0;
    baseExpect(found, "porušení Content-Security-Policy v prohlížeči").toEqual([]);
  }, { auto: true }],
  context: async ({ context }, use) => {
    await guardContext(context);
    await use(context);
  },
  api: async ({}, use) => {
    const created: Api[] = [];
    await use(async (role: Role) => {
      const client = await Api.as(role);
      created.push(client);
      return client;
    });
    await Promise.all(created.map((c) => c.dispose()));
  },
});

export { expect } from "@playwright/test";

/** Polling intervaly pro expect.poll: rychlé první pokusy, pak 1 s. */
export const POLL = { intervals: [250, 500, 1000] };
