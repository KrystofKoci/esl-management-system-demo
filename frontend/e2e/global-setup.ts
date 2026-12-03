/**
 * E2E-2 global setup:
 * 1. ověří, že cíl je opravdu izolovaný E2E stack (`/api/health` -> environment=e2e) — jinak STOP,
 * 2. pro každou roli skutečný login přes /api/auth/login a storageState (localStorage tokeny,
 *    stejné klíče jako frontend src/lib/api.ts). Tokeny se nikdy nevypisují; soubory jsou jen
 *    v /tmp runner kontejneru (ne v artefaktech).
 */
import { request } from "@playwright/test";
import fs from "node:fs";
import { loginTokens } from "./support/api";
import { ROLES } from "./support/data";
import { authFile } from "./support/fixtures";
import { AUTH_DIR, E2E_BASE_URL, assertE2EEnvironment } from "./support/env";

export default async function globalSetup(): Promise<void> {
  assertE2EEnvironment();

  const ctx = await request.newContext({ baseURL: E2E_BASE_URL, ignoreHTTPSErrors: true });
  try {
    const health = await ctx.get("/api/health");
    const body = health.ok() ? await health.json() : {};
    if (body.environment !== "e2e") {
      throw new Error(`Cíl ${E2E_BASE_URL} není E2E stack (environment=${String(body.environment)}) — STOP.`);
    }
  } finally {
    await ctx.dispose();
  }

  fs.mkdirSync(AUTH_DIR, { recursive: true, mode: 0o700 });
  for (const role of ROLES) {
    const tokens = await loginTokens(role);
    const state = {
      cookies: [],
      origins: [
        {
          origin: E2E_BASE_URL,
          localStorage: [
            { name: "access_token", value: tokens.access_token },
            { name: "refresh_token", value: tokens.refresh_token },
          ],
        },
      ],
    };
    fs.writeFileSync(authFile(role), JSON.stringify(state), { mode: 0o600 });
  }
}
