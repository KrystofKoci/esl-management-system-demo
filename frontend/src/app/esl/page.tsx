"use client";

import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Suspense, useEffect, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import { apiFetch } from "@/lib/api";
import { COMPLIANCE_ISSUE_LABELS, DISPLAY_STATE_LABELS, describeWaiting, useNow } from "@/lib/storeSummary";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { ESLDevicePage, Store } from "@/types";

const fetcher = (path: string) => apiFetch<ESLDevicePage>(path);
const storesFetcher = (path: string) => apiFetch<Store[]>(path);

// PERF-2B: server-side stránkování. Načítá se JEN aktuální stránka (dřív celý seznam tenantu —
// 4k ESL = 3 MB každých 10 s) a obnovuje se jen ona. Skrytá záložka se neobnovuje (SWR default).
// 8A-2B-10: obnovování po 30 s (stejně jako souhrny prodejen); mutace na stránce obnovují hned.
const PAGE_SIZES = [25, 50, 100];
const DEFAULT_PAGE_SIZE = 50;
const REFRESH_MS = 30000;
const SEARCH_DEBOUNCE_MS = 300;

const STATUS_LABELS: Record<string, string> = {
  ONLINE: "Online",
  OFFLINE: "Offline",
  LOW_BATTERY: "Low battery",
  ERROR: "Chyba",
};

const SYNC_STATUS_LABELS: Record<string, string> = {
  OUT_OF_SYNC: "Out of sync",
};

function ESLPageContent() {
  const searchParams = useSearchParams();
  const statusFilter = searchParams.get("status");
  const syncStatusFilter = searchParams.get("sync_status");
  // Jediná platná hodnota je "true" - cokoliv jiného v URL (překlep, "1"...)
  // se chová jako filtr vypnutý, ne jako tichá shoda.
  const pendingUpdateFilter = searchParams.get("pending_update") === "true";
  // 8A-2B-9: filtry, na které vedou čítače souhrnu prodejny (stejné podmínky sčítá backend) + prodejna z URL.
  const displayStateFilter = searchParams.get("display_sync_state");
  const backoffFilter = searchParams.get("backoff") === "true";
  const unreachableFilter = searchParams.get("unreachable") === "true";
  // 8A-2B-11B: výjimka zákonných náležitostí cenovky (čítače souhrnu prodejny); neznámá hodnota = filtr vypnutý.
  const complianceParam = searchParams.get("compliance_issue") ?? "";
  const complianceFilter = COMPLIANCE_ISSUE_LABELS[complianceParam] ? complianceParam : "";
  const urlStoreId = searchParams.get("store_id") ?? "";
  const hasActiveFilter = Boolean(
    statusFilter || syncStatusFilter || pendingUpdateFilter || displayStateFilter || backoffFilter || unreachableFilter
      || complianceFilter || urlStoreId,
  );
  const now = useNow(10000);

  // Prodejna, na kterou má uživatel přístup (GET /api/stores je už RBAC-scoped
  // — STORE_MANAGER/STORE_OPERATOR/READ_ONLY dostanou jen své prodejny,
  // SUPER_ADMIN/TENANT_ADMIN všechny v rámci tenantu). Filtr proto nikdy
  // nemůže nabídnout prodejnu mimo backendem povolený scope.
  const { data: stores } = useSWR("/api/stores", storesFetcher, { shouldRetryOnError: false });
  const [storeFilterId, setStoreFilterId] = useState(urlStoreId);
  // Prodejna z odkazu (souhrn prodejny / "Zrušit filtr") má přednost před dřívější volbou ve výběru.
  const [appliedUrlStoreId, setAppliedUrlStoreId] = useState(urlStoreId);
  if (appliedUrlStoreId !== urlStoreId) {
    setAppliedUrlStoreId(urlStoreId);
    setStoreFilterId(urlStoreId);
  }
  const [searchInput, setSearchInput] = useState("");
  const [search, setSearch] = useState("");
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [offset, setOffset] = useState(0);

  useEffect(() => {
    const t = setTimeout(() => setSearch(searchInput.trim()), SEARCH_DEBOUNCE_MS);
    return () => clearTimeout(t);
  }, [searchInput]);

  // Změna filtru/hledání/velikosti stránky vrací na první stránku — už v tomtéž renderu,
  // takže se nikdy nepošle request s novým filtrem a starým offsetem.
  const filterKey = [
    statusFilter, syncStatusFilter, pendingUpdateFilter, displayStateFilter, backoffFilter, unreachableFilter,
    complianceFilter, storeFilterId, search, pageSize,
  ].join("|");
  const [appliedFilterKey, setAppliedFilterKey] = useState(filterKey);
  if (appliedFilterKey !== filterKey) {
    setAppliedFilterKey(filterKey);
    setOffset(0);
  }
  const currentOffset = appliedFilterKey === filterKey ? offset : 0;

  // Všechny filtry běží na backendu PŘED stránkováním (i status/sync_status z dashboard odkazů —
  // dřív se filtrovaly až v prohlížeči nad celým seznamem).
  const eslParams = new URLSearchParams({ limit: String(pageSize), offset: String(currentOffset) });
  if (statusFilter) eslParams.set("status_filter", statusFilter);
  if (syncStatusFilter) eslParams.set("sync_status", syncStatusFilter);
  if (pendingUpdateFilter) eslParams.set("pending_update", "true");
  if (displayStateFilter) eslParams.set("display_sync_state", displayStateFilter);
  if (backoffFilter) eslParams.set("backoff", "true");
  if (unreachableFilter) eslParams.set("unreachable", "true");
  if (complianceFilter) eslParams.set("compliance_issue", complianceFilter);
  // Backoff visibility: ke každému zařízení na stránce i jeho čekající operace (jeden dotaz na stránku).
  eslParams.set("with_waiting", "true");
  if (storeFilterId) eslParams.set("store_id", storeFilterId);
  if (search) eslParams.set("q", search);
  const { data, error, isLoading, isValidating, mutate } = useSWR(`/api/esl?${eslParams.toString()}`, fetcher, {
    refreshInterval: REFRESH_MS,
    keepPreviousData: true,
  });
  const [busyId, setBusyId] = useState<string | null>(null);
  // E2E-2: ruční update jen s ESL_UPDATE (READ_ONLY ho nemá — backend by vrátil 403).
  const { can } = useCurrentUser();
  const canUpdate = can("esl:update");

  const items = data?.items ?? [];
  const total = data?.total ?? 0;
  const pageStart = total === 0 || items.length === 0 ? 0 : currentOffset + 1;
  const pageEnd = Math.min(currentOffset + items.length, total);

  async function handleUpdate(id: string) {
    setBusyId(id);
    try {
      await apiFetch(`/api/esl/${id}/update`, { method: "POST" });
      mutate();  // jen aktuální stránka (stav řádku + počty)
    } catch (err) {
      alert(err instanceof Error ? err.message : "Aktualizace selhala");
    } finally {
      setBusyId(null);
    }
  }

  const activeFilterLabels = [
    statusFilter ? STATUS_LABELS[statusFilter] || statusFilter : null,
    syncStatusFilter ? SYNC_STATUS_LABELS[syncStatusFilter] || syncStatusFilter : null,
    pendingUpdateFilter ? "Čekající aktualizace" : null,
    displayStateFilter ? DISPLAY_STATE_LABELS[displayStateFilter] || displayStateFilter : null,
    backoffFilter ? "Čeká na další pokus" : null,
    unreachableFilter ? "Za offline gateway" : null,
    complianceFilter ? `Cenovka: ${COMPLIANCE_ISSUE_LABELS[complianceFilter]}` : null,
    urlStoreId ? `Prodejna: ${stores?.find((s) => s.id === urlStoreId)?.name ?? "vybraná"}` : null,
  ].filter(Boolean);

  return (
    <AppShell>
      <h1 className="mb-6 text-lg font-semibold">ESL zařízení</h1>

      <div className="mb-4 flex flex-wrap items-center gap-3 text-sm">
        <span className="text-gray-500">
          Filtr:{" "}
          <span className="font-medium text-gray-700">
            {hasActiveFilter ? activeFilterLabels.join(" + ") : "Vše"}
          </span>
        </span>
        {hasActiveFilter && (
          <Link href="/esl" className="text-brand-600 hover:underline">
            Zrušit filtr
          </Link>
        )}
        <label className="flex items-center gap-2 text-gray-500">
          Hledat:
          <input
            type="search"
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && setSearch(searchInput.trim())}
            aria-label="Hledat ESL"
            placeholder="Hardware ID, produkt nebo EAN…"
            className="w-64 rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700"
          />
        </label>
        {/* Prodejna se zobrazí jen má-li uživatel přístup k víc než jedné —
            s jedinou dostupnou prodejnou by "Všechny prodejny" byla zbytečná
            volba bez efektu. */}
        {stores && stores.length > 1 && (
          <label className="ml-auto flex items-center gap-2 text-gray-500">
            Prodejna:
            <select
              value={storeFilterId}
              onChange={(e) => setStoreFilterId(e.target.value)}
              className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700"
            >
              <option value="">Všechny prodejny</option>
              {stores.map((s) => (
                <option key={s.id} value={s.id}>{s.name}</option>
              ))}
            </select>
          </label>
        )}
      </div>

      <div className="max-h-[70vh] overflow-auto rounded-xl border border-gray-200 bg-white" aria-busy={isValidating}>
        <table className="w-full text-sm">
          <thead className="sticky top-0 z-10 bg-gray-50 text-left text-xs uppercase text-gray-500 shadow-sm">
            <tr>
              <th className="px-4 py-3">Hardware ID</th>
              <th className="px-4 py-3">Status</th>
              <th className="px-4 py-3">Baterie</th>
              <th className="px-4 py-3">Sync</th>
              <th className="px-4 py-3">Čekání</th>
              <th className="px-4 py-3">Desired / Actual</th>
              <th className="px-4 py-3">Produkt</th>
              <th className="px-4 py-3">Adapter</th>
              <th className="px-4 py-3" />
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {isLoading && !data && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={9}>Načítám…</td>
              </tr>
            )}
            {error && !data && (
              <tr>
                <td className="px-4 py-4 text-red-600" colSpan={9} role="alert">
                  Seznam ESL se nepodařilo načíst: {error instanceof Error ? error.message : "chyba"}
                </td>
              </tr>
            )}
            {data && items.length === 0 && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={9}>Žádná zařízení neodpovídají filtru.</td>
              </tr>
            )}
            {items.map((d) => (
              <tr key={d.id} data-testid={`esl-row-${d.hardware_id}`}>
                <td className="px-4 py-3 font-mono text-xs">
                  <Link href={`/esl/${d.id}`} className="text-brand-600 hover:underline">
                    {d.hardware_id}
                  </Link>
                </td>
                <td className="px-4 py-3"><StatusBadge status={d.status} /></td>
                <td className="px-4 py-3">{d.battery_percentage != null ? `${d.battery_percentage} %` : "—"}</td>
                <td className="px-4 py-3"><StatusBadge status={d.sync_status} /></td>
                {/* 8A-2B-9: proč zařízení čeká a kdy to systém zkusí znovu (RETRY_WAIT / WAITING_CONNECTIVITY). */}
                <td
                  className="max-w-[16rem] px-4 py-3 text-xs text-amber-700"
                  data-testid={d.waiting_operation ? `esl-waiting-${d.hardware_id}` : undefined}
                >
                  {d.waiting_operation ? describeWaiting(d.waiting_operation, now) : <span className="text-gray-300">—</span>}
                </td>
                <td className="px-4 py-3 text-xs text-gray-600">
                  {d.desired_price != null ? d.desired_price.toFixed(2) : "—"} / {d.actual_price != null ? d.actual_price.toFixed(2) : "—"}
                </td>
                <td className="max-w-[12rem] truncate px-4 py-3 text-xs text-gray-600" title={productLabel(d)}>
                  {productLabel(d)}
                </td>
                <td className="px-4 py-3 text-xs text-gray-400">{d.adapter_type}</td>
                <td className="px-4 py-3">
                  {canUpdate && (
                  <button
                    onClick={() => handleUpdate(d.id)}
                    disabled={busyId === d.id}
                    className="rounded-md bg-brand-500 px-3 py-1 text-xs font-medium text-white hover:bg-brand-600 disabled:opacity-40"
                  >
                    {busyId === d.id ? "…" : "Update"}
                  </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <nav className="mt-3 flex flex-wrap items-center gap-3 text-sm text-gray-600" aria-label="Stránkování ESL">
        <button
          type="button"
          onClick={() => setOffset(Math.max(0, currentOffset - pageSize))}
          disabled={currentOffset === 0}
          aria-label="Předchozí stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          ← Předchozí
        </button>
        <span data-testid="esl-page-range" aria-live="polite">
          {pageStart}–{pageEnd} z {total}
        </span>
        <button
          type="button"
          onClick={() => setOffset(currentOffset + pageSize)}
          disabled={currentOffset + pageSize >= total}
          aria-label="Další stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          Další →
        </button>
        <label className="ml-auto flex items-center gap-2 text-gray-500">
          Na stránku:
          <select
            value={pageSize}
            onChange={(e) => setPageSize(Number(e.target.value))}
            aria-label="Počet ESL na stránku"
            className="rounded-md border border-gray-300 px-2 py-1 text-sm text-gray-700"
          >
            {PAGE_SIZES.map((n) => (
              <option key={n} value={n}>{n}</option>
            ))}
          </select>
        </label>
      </nav>
    </AppShell>
  );
}

// Název přiřazeného produktu přímo ze stránky GET /api/esl (souhrn produktu je součástí odpovědi).
function productLabel(d: { assigned_product_id: string | null; product_name?: string | null }): string {
  if (!d.assigned_product_id) return "Nepřiřazen";
  // Bezpečný fallback: produkt smazán/nedostupný — nikdy nezobrazit prázdno.
  return d.product_name || "Neznámý produkt";
}

export default function ESLListPage() {
  return (
    <Suspense fallback={<div className="p-8 text-sm text-gray-400">Načítám…</div>}>
      <ESLPageContent />
    </Suspense>
  );
}
