// PERF-2B: browserový benchmark /esl a /esl/assign proti izolovanému bench stacku (NEPRODUKČNÍ).
// Spouští se v Playwright image (esl-e2e-playwright:local) na síti esl-bench — viz perf/README.md.
// Env: FRONT (http://frontend:3000), API (http://backend:8000), BENCH_SLUG, BENCH_ADMIN, BENCH_MANAGER,
//      BENCH_PASSWORD, BENCH_ASSIGN_HW (volné ESL v prodejně managera), BENCH_PRODUCT_QUERY, OUT (json cesta).
import { chromium } from "@playwright/test";
import { writeFileSync } from "node:fs";

const FRONT = process.env.FRONT ?? "http://frontend:3000";
const API = process.env.API ?? "http://backend:8000";
const PRODUCT_DETAIL = /\/api\/products\/[0-9a-f-]{36}$/;
const IDLE_MS = Number(process.env.IDLE_MS ?? 30000);

async function login(email) {
  const res = await fetch(`${API}/api/auth/login`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ tenant_slug: process.env.BENCH_SLUG, email, password: process.env.BENCH_PASSWORD }),
  });
  if (!res.ok) throw new Error(`login ${email}: ${res.status}`);
  return res.json();
}

async function openPage(browser, email) {
  const tokens = await login(email);
  const context = await browser.newContext();
  await context.addInitScript(([a, r]) => {
    localStorage.setItem("access_token", a);
    localStorage.setItem("refresh_token", r);
  }, [tokens.access_token, tokens.refresh_token]);
  const page = await context.newPage();
  const log = [];
  page.on("response", async (resp) => {
    const url = new URL(resp.url());
    if (!url.pathname.startsWith("/api/")) return;
    let bytes = 0;
    try { bytes = (await resp.body()).length; } catch { /* navigace mezitím */ }
    log.push({ t: Date.now(), path: url.pathname, search: url.search, status: resp.status(), bytes });
  });
  return { context, page, log };
}

function summarize(entries) {
  const esl = entries.filter((e) => e.path === "/api/esl");
  return {
    api_requests: entries.length,
    api_bytes: entries.reduce((s, e) => s + e.bytes, 0),
    esl_collection_requests: esl.length,
    esl_collection_bytes: esl.reduce((s, e) => s + e.bytes, 0),
    esl_requests_without_limit: esl.filter((e) => !/[?&](limit|hardware_id)=/.test(e.search)).length,
    product_detail_requests: entries.filter((e) => PRODUCT_DETAIL.test(e.path)).length,
    max_esl_response_bytes: Math.max(0, ...esl.map((e) => e.bytes)),
    paths: [...new Set(entries.map((e) => e.path))],
  };
}

async function eslList(browser) {
  const { context, page, log } = await openPage(browser, process.env.BENCH_ADMIN);
  const start = Date.now();
  await page.goto(`${FRONT}/esl`);
  await page.locator('[data-testid^="esl-row-"]').first().waitFor({ timeout: 60000 });
  const usableMs = Date.now() - start;
  const rows = await page.locator('[data-testid^="esl-row-"]').count();
  const range = await page.getByTestId("esl-page-range").textContent();
  await page.waitForTimeout(1500);
  const initial = summarize(log);
  const mark = log.length;
  await page.waitForTimeout(IDLE_MS);
  const background = summarize(log.slice(mark));
  await page.getByRole("button", { name: "Další stránka" }).click();
  await page.getByTestId("esl-page-range").filter({ hasText: /^51–/ }).waitFor();
  const afterNext = summarize(log.slice(mark));
  await context.close();
  return { time_until_table_usable_ms: usableMs, rows_rendered: rows, page_range: range, initial,
           background_idle_ms: IDLE_MS, background, after_next_page: afterNext };
}

async function assign(browser) {
  const { context, page, log } = await openPage(browser, process.env.BENCH_MANAGER);
  const start = Date.now();
  await page.goto(`${FRONT}/esl/assign`);
  const scanner = page.getByRole("textbox", { name: "Hardware ID zařízení" });
  await scanner.waitFor();
  await page.waitForTimeout(1000);
  const initial = summarize(log);
  const hw = process.env.BENCH_ASSIGN_HW;
  const lookupStart = Date.now();
  await scanner.fill(hw);
  await scanner.press("Enter");
  await page.getByText(hw, { exact: true }).waitFor();
  const lookupMs = Date.now() - lookupStart;
  await page.getByRole("textbox", { name: "Hledat produkt" }).fill(process.env.BENCH_PRODUCT_QUERY ?? "Madeta");
  await page.getByRole("button", { name: "Hledat", exact: true }).click();
  const productButton = page.locator("button", { hasText: " — " }).first();
  await productButton.waitFor();
  await productButton.click();
  const assignStart = Date.now();
  await page.getByRole("button", { name: new RegExp(`^Přiřadit ${hw} → `) }).click();
  await page.getByText(`Hotovo — ${hw} přiřazeno`).waitFor({ timeout: 60000 });
  const assignMs = Date.now() - assignStart;
  const total = summarize(log);
  await context.close();
  return { page_open_ms: lookupStart - start, initial, exact_lookup_ms: lookupMs, assignment_ms: assignMs, total };
}

const browser = await chromium.launch();
try {
  const result = { list: await eslList(browser), assign: await assign(browser) };
  const text = JSON.stringify(result, null, 2);
  console.log(text);
  if (process.env.OUT) writeFileSync(process.env.OUT, text);
} finally {
  await browser.close();
}
