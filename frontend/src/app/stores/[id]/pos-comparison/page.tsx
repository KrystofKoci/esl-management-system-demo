"use client";

import Link from "next/link";
import { useParams } from "next/navigation";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiDownload, apiFetch } from "@/lib/api";
import { describeApiError } from "@/lib/storeHelpers";
import { DispatchMode, ModeBadge, SUMMARY_REFRESH_MS, formatAgo, formatDuration, useNow } from "@/lib/storeSummary";

type Kind = "PRICE_PARITY" | "SHELF_POS";
type Category = "DIFFERS" | "ONLY_OURS" | "ONLY_POS" | "ROUNDING";

interface Difference {
  id: string;
  kind: Kind;
  category: Category;
  product_code: string;
  product_name: string | null;
  device_id: string | null;
  hardware_id: string | null;
  our_price: number | null;
  pos_price: number | null;
  shelf_price: number | null;
  difference: number | null;
  mismatch_since: string;
  resolved_at: string | null;
  window_seconds: number | null;
}

interface ComparisonPage {
  store_id: string;
  store_name: string;
  dispatch_mode: DispatchMode;
  compares_with_pos: boolean;
  shelf_compared: boolean;
  source_kind: string | null;
  threshold_seconds: number;
  items: Difference[];
  total: number;
  limit: number;
  offset: number;
  counts: Partial<Record<Kind, Partial<Record<Category, number>>>>;
  unlabelled_count: number;
  last_run: { started_at: string; pairs_compared: number; stores_compared: number; differences_open: number } | null;
  can_run: boolean;
}

const fetcher = (path: string) => apiFetch<ComparisonPage>(path);
const PAGE_SIZE = 50;
const KIND_LABELS: Record<Kind, string> = { PRICE_PARITY: "Cena systém × pokladna", SHELF_POS: "Regál × pokladna" };
const CATEGORY_LABELS: Record<Category, string> = {
  DIFFERS: "Liší se", ONLY_OURS: "Jen u nás", ONLY_POS: "Bez cenovky", ROUNDING: "Jen zaokrouhlení",
};
const CATEGORY_TONE: Record<Category, string> = {
  DIFFERS: "bg-red-100 text-red-700", ONLY_OURS: "bg-amber-100 text-amber-700", ONLY_POS: "bg-gray-100 text-gray-600",
  ROUNDING: "bg-gray-100 text-gray-600",
};

const money = (value: number | null) => (value === null ? "—" : `${value.toFixed(2).replace(".", ",")} Kč`);
const sumCounts = (counts: Partial<Record<Category, number>> | undefined) =>
  Object.values(counts ?? {}).reduce((total, value) => total + (value ?? 0), 0);

/**
 * 8A-2B-11: „Porovnání s pokladnou“ pro jednu prodejnu — rozdíly mezi cenou systému / cenou na regálu a cenou
 * pokladny (produkt, naše cena, pokladna, rozdíl, od kdy). Jen zobrazuje: rozdíly se nikdy neopravují automaticky.
 * Čte GET /api/stores/{id}/pos-comparison (stránkovaně, obnova nejvýš jednou za 30 s); export jde přes API jako CSV.
 */
export default function PosComparisonPage() {
  const params = useParams<{ id: string }>();
  const storeId = params.id;
  const [kind, setKind] = useState<Kind | "">("");
  const [category, setCategory] = useState<Category | "">("");
  const [status, setStatus] = useState<"open" | "resolved" | "all">("open");
  const [offset, setOffset] = useState(0);
  const [busy, setBusy] = useState<"run" | "export" | null>(null);
  const [message, setMessage] = useState<{ tone: "ok" | "error"; text: string } | null>(null);
  const now = useNow();

  const query = new URLSearchParams({ status, limit: String(PAGE_SIZE), offset: String(offset) });
  if (kind) query.set("kind", kind);
  if (category) query.set("category", category);
  const { data, error, mutate } = useSWR(storeId ? `/api/stores/${storeId}/pos-comparison?${query.toString()}` : null, fetcher, {
    refreshInterval: SUMMARY_REFRESH_MS, keepPreviousData: true, shouldRetryOnError: false,
  });
  // 8A-2B-11P: produkty pokladny bez cenovky v prodejně jsou jen informace — do počtu rozdílů se nepočítají.
  const unlabelled = data?.unlabelled_count ?? 0;

  function changeFilter(apply: () => void) {
    apply();
    setOffset(0);
  }

  async function runNow() {
    setBusy("run");
    setMessage(null);
    try {
      const result = await apiFetch<{ differences_open?: number; pairs_compared?: number; skipped?: string }>(
        "/api/pos/comparison/run", { method: "POST" });
      setMessage({
        tone: "ok",
        text: result.skipped
          ? "Porovnání právě běží — zkuste to za chvíli."
          : `Porovnáno ${result.pairs_compared} dvojic prodejna × produkt, otevřených rozdílů v síti: ${result.differences_open}.`,
      });
      mutate();
    } catch (e) {
      setMessage({ tone: "error", text: describeApiError(e, "Porovnání se nepodařilo spustit") });
    } finally {
      setBusy(null);
    }
  }

  async function exportCsv() {
    setBusy("export");
    setMessage(null);
    const exportQuery = new URLSearchParams({ status });
    if (kind) exportQuery.set("kind", kind);
    if (category) exportQuery.set("category", category);
    try {
      await apiDownload(`/api/stores/${storeId}/pos-comparison/export?${exportQuery.toString()}`, "porovnani-s-pokladnou.csv");
    } catch (e) {
      setMessage({ tone: "error", text: describeApiError(e, "Export se nepodařil") });
    } finally {
      setBusy(null);
    }
  }

  const items = data?.items ?? [];
  const total = data?.total ?? 0;

  return (
    <AppShell>
      <Link href={`/stores/${storeId}`} className="text-sm text-brand-600 hover:underline">← Zpět na prodejnu</Link>
      <div className="mb-4 mt-3 flex flex-wrap items-center gap-3">
        <h1 className="text-lg font-semibold">Porovnání s pokladnou{data ? ` — ${data.store_name}` : ""}</h1>
        {data && <ModeBadge mode={data.dispatch_mode} />}
        <div className="ml-auto flex gap-2">
          {data?.can_run && (
            <button
              type="button" onClick={runNow} disabled={busy !== null} data-testid="pos-run"
              className="rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-700 hover:bg-gray-50 disabled:opacity-40"
            >
              {busy === "run" ? "Porovnávám…" : "Porovnat teď"}
            </button>
          )}
          <button
            type="button" onClick={exportCsv} disabled={busy !== null || !data} data-testid="pos-export"
            className="rounded-lg bg-brand-500 px-3 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
          >
            {busy === "export" ? "Exportuji…" : "Export CSV"}
          </button>
        </div>
      </div>

      {error && (
        <p role="alert" className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">
          {describeApiError(error, "Porovnání se nepodařilo načíst")}
        </p>
      )}
      {message && (
        <p role="status" data-testid="pos-message"
           className={`mb-4 rounded-md px-3 py-2 text-sm ${message.tone === "ok" ? "bg-green-50 text-green-700" : "bg-red-50 text-red-600"}`}>
          {message.text}
        </p>
      )}

      {data && (
        <>
          <div className="mb-4 grid grid-cols-2 gap-3 md:grid-cols-4" data-testid="pos-summary">
            <div className="rounded-lg border border-gray-200 bg-white px-4 py-3">
              <div className="text-xs text-gray-500">Cena systém × pokladna</div>
              <div className="mt-0.5 text-xl font-semibold text-gray-900" data-testid="pos-count-parity">{sumCounts(data.counts.PRICE_PARITY) - unlabelled}</div>
              {unlabelled > 0 && (
                <button type="button" onClick={() => changeFilter(() => setCategory("ONLY_POS"))}
                        className="mt-1 text-left text-xs text-gray-500 underline-offset-2 hover:underline" data-testid="pos-count-unlabelled"
                        title="Produkty z pokladny, které v této prodejně nemají cenovku. Nejde o nesoulad — nepočítají se do rozdílů ani výjimek.">
                  + {unlabelled} bez cenovky (informativně)
                </button>
              )}
            </div>
            <div className="rounded-lg border border-gray-200 bg-white px-4 py-3">
              <div className="text-xs text-gray-500">Regál × pokladna</div>
              <div className={`mt-0.5 text-xl font-semibold ${sumCounts(data.counts.SHELF_POS) > 0 ? "text-red-600" : "text-gray-900"}`} data-testid="pos-count-shelf">
                {data.shelf_compared ? sumCounts(data.counts.SHELF_POS) : "—"}
              </div>
            </div>
            <div className="rounded-lg border border-gray-200 bg-white px-4 py-3">
              <div className="text-xs text-gray-500">Poslední porovnání</div>
              <div className="mt-0.5 text-sm font-medium text-gray-900">{data.last_run ? formatAgo(data.last_run.started_at, now) : "ještě neproběhlo"}</div>
            </div>
            <div className="rounded-lg border border-gray-200 bg-white px-4 py-3">
              <div className="text-xs text-gray-500">Zdroj cen pokladny</div>
              <div className="mt-0.5 text-sm font-medium text-gray-900">{data.source_kind ?? "není nastaven"}</div>
            </div>
          </div>
          <p className="mb-4 text-xs text-gray-500">
            {!data.compares_with_pos
              ? "Prodejna je pozastavená — s pokladnou se neporovnává."
              : data.shelf_compared
                ? `Rozdíl regál × pokladna starší než ${formatDuration(data.threshold_seconds)} je výjimka a otevírá incident.`
                : "Ve stínovém režimu se porovnává jen cena systému s pokladnou; regál se porovnává až v ostrém provozu."}
            {" "}Rozdíly se jen hlásí — nic se neopravuje automaticky.
          </p>
        </>
      )}

      <div className="mb-3 flex flex-wrap items-center gap-x-5 gap-y-2 text-sm text-gray-600">
        <label className="flex items-center gap-2">
          Druh:
          <select value={kind} aria-label="Filtr druhu porovnání" onChange={(e) => changeFilter(() => setKind(e.target.value as Kind | ""))}
                  className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700">
            <option value="">Vše</option>
            {(Object.keys(KIND_LABELS) as Kind[]).map((value) => <option key={value} value={value}>{KIND_LABELS[value]}</option>)}
          </select>
        </label>
        <label className="flex items-center gap-2">
          Kategorie:
          <select value={category} aria-label="Filtr kategorie rozdílu" onChange={(e) => changeFilter(() => setCategory(e.target.value as Category | ""))}
                  className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700">
            <option value="">Všechny rozdíly</option>
            {(Object.keys(CATEGORY_LABELS) as Category[]).map((value) => <option key={value} value={value}>{CATEGORY_LABELS[value]}</option>)}
          </select>
        </label>
        <label className="flex items-center gap-2">
          Stav:
          <select value={status} aria-label="Filtr stavu rozdílu" onChange={(e) => changeFilter(() => setStatus(e.target.value as "open" | "resolved" | "all"))}
                  className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700">
            <option value="open">Otevřené</option>
            <option value="resolved">Vyřešené</option>
            <option value="all">Všechny</option>
          </select>
        </label>
      </div>

      <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm" data-testid="pos-differences">
          <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
            <tr>
              <th className="px-4 py-3">Produkt</th>
              <th className="px-4 py-3">Druh</th>
              <th className="px-4 py-3">Kategorie</th>
              <th className="px-4 py-3 text-right">Naše cena</th>
              <th className="px-4 py-3 text-right">Na regálu</th>
              <th className="px-4 py-3 text-right">Pokladna</th>
              <th className="px-4 py-3 text-right">Rozdíl</th>
              <th className="px-4 py-3">Od kdy</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {data && items.length === 0 && (
              <tr>
                <td colSpan={8} className="px-4 py-6 text-center text-gray-400" data-testid="pos-empty">
                  {status === "open" ? "Žádné otevřené rozdíly." : "Žádné rozdíly neodpovídají filtru."}
                </td>
              </tr>
            )}
            {items.map((item) => (
              <tr key={item.id} data-testid={`pos-row-${item.product_code}`} data-kind={item.kind} data-category={item.category}>
                <td className="px-4 py-2">
                  <div className="font-medium text-gray-800">{item.product_name ?? "Neznámý produkt"}</div>
                  <div className="text-xs text-gray-400">
                    EAN {item.product_code}
                    {item.device_id && item.hardware_id && (
                      <> · <Link href={`/esl/${item.device_id}`} className="text-brand-600 hover:underline">{item.hardware_id}</Link></>
                    )}
                  </div>
                </td>
                <td className="px-4 py-2 text-gray-600">{KIND_LABELS[item.kind]}</td>
                <td className="px-4 py-2">
                  <span className={`inline-block rounded-full px-2.5 py-0.5 text-xs font-medium ${CATEGORY_TONE[item.category]}`}>
                    {CATEGORY_LABELS[item.category]}
                  </span>
                </td>
                <td className="px-4 py-2 text-right text-gray-800">{money(item.our_price)}</td>
                <td className="px-4 py-2 text-right text-gray-800">{money(item.shelf_price)}</td>
                <td className="px-4 py-2 text-right text-gray-800">{money(item.pos_price)}</td>
                <td className="px-4 py-2 text-right font-medium text-gray-900">{money(item.difference)}</td>
                <td className="px-4 py-2 text-xs text-gray-500">
                  {item.resolved_at
                    ? `vyřešeno, okno ${item.window_seconds === null ? "—" : formatDuration(item.window_seconds)}`
                    : formatAgo(item.mismatch_since, now)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <nav className="mt-3 flex flex-wrap items-center gap-3 text-sm text-gray-600" aria-label="Stránkování rozdílů">
        <button type="button" onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))} disabled={offset === 0}
                className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40">
          ← Předchozí
        </button>
        <span data-testid="pos-range">{items.length === 0 ? 0 : offset + 1}–{offset + items.length} z {total}</span>
        <button type="button" onClick={() => setOffset(offset + PAGE_SIZE)} disabled={offset + PAGE_SIZE >= total}
                className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40">
          Další →
        </button>
      </nav>
    </AppShell>
  );
}
