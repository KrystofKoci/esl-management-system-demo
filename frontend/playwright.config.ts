/**
 * E2E-2: Playwright konfigurace — spouští se VÝHRADNĚ v runner kontejneru izolovaného
 * E2E stacku (python scripts/e2e.py). baseURL je pevně E2E proxy, nelze ho přepsat.
 */
import { defineConfig, devices } from "@playwright/test";
import path from "node:path";
import { ARTIFACTS_DIR, E2E_BASE_URL, assertE2EEnvironment } from "./e2e/support/env";

assertE2EEnvironment();

const CI = !!process.env.CI;

export default defineConfig({
  testDir: "./e2e/tests",
  globalSetup: "./e2e/global-setup.ts",
  fullyParallel: false,
  workers: 1,
  retries: CI ? 1 : 0,
  forbidOnly: CI,
  // Celý test (včetně čekání na beat reconcile ~10 s a retry cykly simulátoru).
  timeout: 120_000,
  expect: { timeout: 15_000 },
  outputDir: path.join(ARTIFACTS_DIR, "test-results"),
  reporter: [
    ["list"],
    ["html", { outputFolder: path.join(ARTIFACTS_DIR, "playwright-report"), open: "never" }],
  ],
  use: {
    baseURL: E2E_BASE_URL,
    // Caddy `tls internal` (vlastní CA E2E stacku) — jen pro tento izolovaný host.
    ignoreHTTPSErrors: true,
    locale: "cs-CZ",
    trace: "on-first-retry",
    screenshot: "only-on-failure",
    video: "retain-on-failure",
    actionTimeout: 15_000,
    navigationTimeout: 30_000,
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
});
