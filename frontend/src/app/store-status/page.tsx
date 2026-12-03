"use client";

import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Suspense, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import {
  DISPATCH_MODES, DispatchMode, Freshness, HEALTH_LABELS, HealthBadge, MODE_LABELS, ModeBadge, StoreHealth, StoreSummaryPage,
  SUMMARY_REFRESH_MS, UNASSIGNED_GROUP, eslHref, formatAgo, useNow,
} from "@/lib/storeSummary";

const fetcher = (path: string) => apiFetch<StoreSummaryPage>(path);
const PAGE_SIZE = 50;
const HEALTH_VALUES: StoreHealth[] = ["OFFLINE", "DEGRADED", "ONLINE", "UNKNOWN"];

function Count({ value, href, tone }: { value: number; href: string; tone?: string }) {
  if (value === 0) return <span className="text-gray-300">0</span>;
  return (
    <Link href={href} className={`font-medium hover:underline ${tone || "text-gray-900"}`}>
      {value}
    </Link>
  );
}

/**
 * 8A-2B-9: stav prodejen — management by exception (§24). Tabulka je řazená "nejhorší první" (offline ->
 * degradované -> s incidenty -> se selháním -> ostatní; řadí backend) a ve výchozím stavu ukazuje JEN prodejny,
 * které vyžadují pozornost. Čte se výhradně persisted souhrn (GET /api/stores/summary) — žádný seznam zařízení;
 * obnovuje se jednou za 30 s a stáří souhrnu je vždy vidět. Čísla vedou na seznam ESL se stejným filtrem.
 */
function StoreStatusContent() {
  const searchParams = useSearchParams();
  const urlHealth = searchParams.get("health");
  const initialHealth = HEALTH_VALUES.includes(urlHealth as StoreHealth) ? (urlHealth as StoreHealth) : "";
  // Odkaz z dashboardu na konkrétní stav (nebo na všechny prodejny) vypíná "Jen výjimky" — jinak by např.
  // "v pořádku" ukázal prázdnou tabulku.
  // 8A-2B-9B: proklik ze skupiny dashboardu (region / město; "__none__" = Nezařazeno) zúží seznam na skupinu.
  const region = searchParams.get("region");
  const city = searchParams.get("city");
  const group = region !== null ? { label: "Region", value: region } : city !== null ? { label: "Město", value: city } : null;
  const urlMode = searchParams.get("mode");
  const initialMode = DISPATCH_MODES.includes(urlMode as DispatchMode) ? (urlMode as DispatchMode) : "";
  // Odkaz na konkrétní režim (stejně jako na konkrétní stav) vypíná "Jen výjimky": prodejna ve stínovém režimu
  // výjimkou být nemusí a tabulka by jinak vyšla prázdná.
  const [exceptionsOnly, setExceptionsOnly] = useState(!(initialHealth || initialMode || searchParams.get("all") === "1"));
  const [health, setHealth] = useState<StoreHealth | "">(initialHealth);
  const [withIncidents, setWithIncidents] = useState(false);
  const [withFailed, setWithFailed] = useState(false);
  const [withBackoff, setWithBackoff] = useState(false);
  // 8A-2B-11: filtr režimu prodejny (i z odkazu dashboardu ?mode=SHADOW) a prodejen s rozdílem cen proti pokladně.
  const [mode, setMode] = useState<DispatchMode | "">(initialMode);
  const [withPriceMismatch, setWithPriceMismatch] = useState(false);
  const [offset, setOffset] = useState(0);
  const now = useNow();

  const filterKey = [exceptionsOnly, health, withIncidents, withFailed, withBackoff, mode, withPriceMismatch].join("|");
  const [appliedFilterKey, setAppliedFilterKey] = useState(filterKey);
  if (appliedFilterKey !== filterKey) {
    setAppliedFilterKey(filterKey);
    setOffset(0);
  }
  const currentOffset = appliedFilterKey === filterKey ? offset : 0;

  const params = new URLSearchParams({ limit: String(PAGE_SIZE), offset: String(currentOffset) });
  if (exceptionsOnly) params.set("exceptions_only", "true");
  if (health) params.set("health", health);
  if (withIncidents) params.set("has_open_incidents", "true");
  if (withFailed) params.set("has_failed", "true");
  if (withBackoff) params.set("has_backoff", "true");
  if (mode) params.set("mode", mode);
  if (withPriceMismatch) params.set("has_price_mismatch", "true");
  if (region !== null) params.set("region", region);
  if (city !== null) params.set("city", city);
  const { data, error, isLoading, isValidating } = useSWR(`/api/stores/summary?${params.toString()}`, fetcher, {
    refreshInterval: SUMMARY_REFRESH_MS,
    keepPreviousData: true,
  });

  const items = data?.items ?? [];
  const total = data?.total ?? 0;
  const pageStart = items.length === 0 ? 0 : currentOffset + 1;
  const pageEnd = currentOffset + items.length;

  return (
    <AppShell>
      <div className="mb-6 flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-lg font-semibold">Stav prodejen</h1>
        <Freshness value={data} now={now} />
      </div>

      {group && (
        <p data-testid="store-status-group" className="mb-3 flex flex-wrap items-center gap-2 text-sm text-gray-700">
          <span>
            {group.label}: <span className="font-medium">{group.value === UNASSIGNED_GROUP ? "Nezařazeno" : group.value}</span>
          </span>
          <Link href="/store-status?all=1" className="text-brand-700 hover:underline">
            zobrazit všechny prodejny
          </Link>
        </p>
      )}
      <div className="mb-4 flex flex-wrap items-center gap-x-5 gap-y-2 text-sm text-gray-600">
        <label className="flex items-center gap-2 font-medium text-gray-800">
          <input
            type="checkbox"
            checked={exceptionsOnly}
            onChange={(e) => setExceptionsOnly(e.target.checked)}
            className="h-4 w-4 rounded border-gray-300"
          />
          Jen výjimky
        </label>
        <label className="flex items-center gap-2">
          Stav:
          <select
            value={health}
            onChange={(e) => setHealth(e.target.value as StoreHealth | "")}
            aria-label="Filtr stavu prodejny"
            className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700"
          >
            <option value="">Všechny stavy</option>
            {HEALTH_VALUES.map((value) => (
              <option key={value} value={value}>{HEALTH_LABELS[value]}</option>
            ))}
          </select>
        </label>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={withIncidents} onChange={(e) => setWithIncidents(e.target.checked)} className="h-4 w-4 rounded border-gray-300" />
          S otevřenými incidenty
        </label>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={withFailed} onChange={(e) => setWithFailed(e.target.checked)} className="h-4 w-4 rounded border-gray-300" />
          Se selháním
        </label>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={withBackoff} onChange={(e) => setWithBackoff(e.target.checked)} className="h-4 w-4 rounded border-gray-300" />
          Čekající na další pokus
        </label>
        <label className="flex items-center gap-2">
          Režim:
          <select
            value={mode}
            onChange={(e) => setMode(e.target.value as DispatchMode | "")}
            aria-label="Filtr režimu prodejny"
            className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700"
          >
            <option value="">Všechny režimy</option>
            {DISPATCH_MODES.map((value) => (
              <option key={value} value={value}>{MODE_LABELS[value]}</option>
            ))}
          </select>
        </label>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={withPriceMismatch} onChange={(e) => setWithPriceMismatch(e.target.checked)} className="h-4 w-4 rounded border-gray-300" />
          S rozdílem cen proti pokladně
        </label>
      </div>

      {error && !data && (
        <p role="alert" className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">
          Stav prodejen se nepodařilo načíst: {error instanceof Error ? error.message : "chyba"}
        </p>
      )}

      <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white" aria-busy={isValidating}>
        <table className="w-full text-sm" data-testid="store-status-table">
          <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
            <tr>
              <th className="px-4 py-3">Prodejna</th>
              <th className="px-4 py-3">Stav</th>
              <th className="px-4 py-3">Režim</th>
              <th className="px-4 py-3">Gateway online</th>
              <th className="px-4 py-3 text-right">ESL</th>
              <th className="px-4 py-3 text-right">Čeká</th>
              <th className="px-4 py-3 text-right">Selhalo</th>
              <th className="px-4 py-3 text-right">Další pokus</th>
              <th className="px-4 py-3 text-right">Incidenty</th>
              <th className="px-4 py-3 text-right">Rozdíly cen</th>
              <th className="px-4 py-3">Nejstarší čekající</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {isLoading && !data && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={11}>Načítám…</td>
              </tr>
            )}
            {data && items.length === 0 && (
              <tr>
                <td className="px-4 py-6 text-center text-gray-400" colSpan={11} data-testid="store-status-empty">
                  {exceptionsOnly
                    ? "Žádná prodejna nevyžaduje pozornost."
                    : "Žádná prodejna neodpovídá filtru."}
                </td>
              </tr>
            )}
            {items.map((s) => (
              <tr key={s.store_id} data-testid={`store-status-row-${s.store_name}`} data-exception={s.is_exception ? "true" : "false"}>
                <td className="px-4 py-3">
                  <Link href={`/stores/${s.store_id}`} className="font-medium text-gray-800 hover:text-brand-600 hover:underline">
                    {s.store_name}
                  </Link>
                  {s.city && <span className="ml-2 text-xs text-gray-400">{s.city}</span>}
                </td>
                <td className="px-4 py-3"><HealthBadge health={s.store_health} /></td>
                <td className="px-4 py-3"><ModeBadge mode={s.dispatch_mode} /></td>
                <td className="px-4 py-3 text-gray-600">
                  <span className={s.gateways_online < s.gateways_total ? "font-medium text-amber-700" : ""}>
                    {s.gateways_online} / {s.gateways_total}
                  </span>
                </td>
                <td className="px-4 py-3 text-right"><Count value={s.device_total} href={eslHref({}, s.store_id)} /></td>
                <td className="px-4 py-3 text-right">
                  <Count value={s.device_pending} href={eslHref({ display_sync_state: "PENDING" }, s.store_id)} />
                </td>
                <td className="px-4 py-3 text-right">
                  <Count value={s.device_failed} tone="text-red-600" href={eslHref({ display_sync_state: "FAILED" }, s.store_id)} />
                </td>
                <td className="px-4 py-3 text-right">
                  <Count value={s.device_backoff} tone="text-amber-700" href={eslHref({ backoff: "true" }, s.store_id)} />
                </td>
                <td className="px-4 py-3 text-right">
                  <Count value={s.open_incidents} tone="text-red-600" href={`/stores/${s.store_id}#incidents`} />
                </td>
                <td className="px-4 py-3 text-right" data-testid={`store-status-price-${s.store_name}`} title={s.price_exception ?? undefined}>
                  <Count
                    value={(s.price_mismatch_count ?? 0) + (s.shelf_pos_mismatch_count ?? 0)}
                    tone={s.price_exception ? "text-red-600" : "text-amber-700"}
                    href={`/stores/${s.store_id}/pos-comparison`}
                  />
                </td>
                <td className="px-4 py-3 text-xs text-gray-500">{formatAgo(s.oldest_pending_at, now)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <nav className="mt-3 flex flex-wrap items-center gap-3 text-sm text-gray-600" aria-label="Stránkování prodejen">
        <button
          type="button"
          onClick={() => setOffset(Math.max(0, currentOffset - PAGE_SIZE))}
          disabled={currentOffset === 0}
          aria-label="Předchozí stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          ← Předchozí
        </button>
        <span data-testid="store-status-range" aria-live="polite">
          {pageStart}–{pageEnd} z {total}
        </span>
        <button
          type="button"
          onClick={() => setOffset(currentOffset + PAGE_SIZE)}
          disabled={currentOffset + PAGE_SIZE >= total}
          aria-label="Další stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          Další →
        </button>
      </nav>
    </AppShell>
  );
}

export default function StoreStatusPage() {
  return (
    <Suspense fallback={<div className="p-8 text-sm text-gray-400">Načítám…</div>}>
      <StoreStatusContent />
    </Suspense>
  );
}
