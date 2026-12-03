"use client";

import Link from "next/link";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { canWriteCampaigns } from "@/lib/campaignAccess";
import { Campaign } from "@/types/campaign";
import { Store } from "@/types";

const campaignsFetcher = (path: string) => apiFetch<Campaign[]>(path);

const PAGE_SIZE = 50;
const storesFetcher = (path: string) => apiFetch<Store[]>(path);

const STATUS_OPTIONS: { value: string; label: string }[] = [
  { value: "", label: "Všechny stavy" },
  { value: "DRAFT", label: "Koncept" },
  { value: "SCHEDULED", label: "Naplánováno" },
  { value: "ACTIVE", label: "Aktivní" },
  { value: "ENDED", label: "Ukončeno" },
  { value: "CANCELLED", label: "Zrušeno" },
];

const BACKGROUND_LABELS: Record<string, string> = {
  WHITE: "Bílé",
  YELLOW: "Žluté",
  RED: "Červené",
};

function formatDateTime(iso: string): string {
  try {
    return new Date(iso).toLocaleString("cs-CZ");
  } catch {
    return iso;
  }
}

export default function CampaignsPage() {
  const { role } = useCurrentUser();
  const canWrite = canWriteCampaigns(role);
  const [statusFilter, setStatusFilter] = useState("");
  const [storeFilterId, setStoreFilterId] = useState("");
  const [q, setQ] = useState("");

  // GET /api/stores je už RBAC-scoped (STORE_MANAGER/STORE_OPERATOR/READ_ONLY
  // dostanou jen své prodejny) — stejný vzor jako esl/page.tsx a
  // admin/users/page.tsx, žádná vlastní store-scope logika na frontendu
  // (zadání PROMO-3A6A bod 7).
  const { data: stores } = useSWR("/api/stores", storesFetcher, { shouldRetryOnError: false });

  // Všechny tři filtry jsou skutečné backend query parametry — GET
  // /api/promotions/campaigns podporuje `status`, `store_id`, `q` nativně
  // (viz app/api/routes/campaigns.py::list_campaigns), ne klientské
  // filtrování (zadání bod 7 "Používej pouze parametry, které backend
  // skutečně podporuje"). `status` se posílá backendu jako `derived_status`
  // hodnota (DRAFT/SCHEDULED/ACTIVE/ENDED/CANCELLED) — backend je jediný, kdo
  // ACTIVE/ENDED odvozuje (zadání bod 8).
  // PERF-2D: stránkování v SQL (dřív se zobrazilo jen prvních 50 kampaní bez možnosti dalších).
  // Seznam zůstává polem — o existenci další stránky rozhoduje načtení PAGE_SIZE + 1 řádků.
  // Změna filtru vrací na první stránku (v tomtéž renderu, bez requestu se starým offsetem).
  const [offset, setOffset] = useState(0);
  const filterKey = [statusFilter, storeFilterId, q.trim()].join("|");
  const [appliedFilterKey, setAppliedFilterKey] = useState(filterKey);
  if (appliedFilterKey !== filterKey) {
    setAppliedFilterKey(filterKey);
    setOffset(0);
  }
  const currentOffset = appliedFilterKey === filterKey ? offset : 0;

  const params = new URLSearchParams({ limit: String(PAGE_SIZE + 1), offset: String(currentOffset) });
  if (statusFilter) params.set("status", statusFilter);
  if (storeFilterId) params.set("store_id", storeFilterId);
  if (q.trim()) params.set("q", q.trim());
  const apiUrl = `/api/promotions/campaigns?${params.toString()}`;

  const { data: rows, isLoading, error } = useSWR(apiUrl, campaignsFetcher, {
    shouldRetryOnError: false,
    keepPreviousData: true,
  });
  const data = rows?.slice(0, PAGE_SIZE);
  const hasNextPage = (rows?.length ?? 0) > PAGE_SIZE;
  const pageStart = data && data.length > 0 ? currentOffset + 1 : 0;
  const pageEnd = currentOffset + (data?.length ?? 0);

  const hasActiveFilter = Boolean(statusFilter || storeFilterId || q.trim());

  function resetFilters() {
    setStatusFilter("");
    setStoreFilterId("");
    setQ("");
  }

  return (
    <AppShell>
      <div className="mb-6 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Kampaně</h1>
        {canWrite && (
          <Link
            href="/campaigns/new"
            className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600"
          >
            Nová kampaň
          </Link>
        )}
      </div>

      <div className="mb-4 flex flex-wrap items-end gap-3 rounded-xl border border-gray-200 bg-white p-4">
        <div>
          <label className="mb-1 block text-xs font-medium text-gray-500">Stav</label>
          <select
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          >
            {STATUS_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>{opt.label}</option>
            ))}
          </select>
        </div>
        {/* Prodejna se zobrazí jen má-li uživatel přístup k víc než jedné —
            stejná podmínka jako esl/page.tsx (s jedinou dostupnou prodejnou
            by "Všechny prodejny" byla zbytečná volba bez efektu). */}
        {stores && stores.length > 1 && (
          <div>
            <label className="mb-1 block text-xs font-medium text-gray-500">Prodejna</label>
            <select
              value={storeFilterId}
              onChange={(e) => setStoreFilterId(e.target.value)}
              className="rounded-md border border-gray-300 px-3 py-2 text-sm"
            >
              <option value="">Všechny prodejny</option>
              {stores.map((s) => (
                <option key={s.id} value={s.id}>{s.name}</option>
              ))}
            </select>
          </div>
        )}
        <div className="min-w-[12rem] flex-1">
          <label className="mb-1 block text-xs font-medium text-gray-500">Hledat</label>
          <input
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder="Hledat podle názvu…"
            className="w-full rounded-md border border-gray-300 px-3 py-2 text-sm"
          />
        </div>
        {hasActiveFilter && (
          <button
            onClick={resetFilters}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm text-gray-600 hover:bg-gray-50"
          >
            Zrušit filtry
          </button>
        )}
      </div>

      <div className="max-h-[70vh] overflow-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm">
          <thead className="sticky top-0 z-10 bg-gray-50 text-left text-xs uppercase text-gray-500 shadow-sm">
            <tr>
              <th className="px-4 py-3">Název</th>
              <th className="px-4 py-3">Stav</th>
              <th className="px-4 py-3">Od</th>
              <th className="px-4 py-3">Do</th>
              <th className="px-4 py-3">Prodejny (počet)</th>
              <th className="px-4 py-3">Produkty (počet)</th>
              <th className="px-4 py-3">Pozadí</th>
              <th className="px-4 py-3">Šablona</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {isLoading && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={8}>Načítám…</td>
              </tr>
            )}
            {error && (
              <tr>
                <td className="px-4 py-4 text-red-600" colSpan={8}>{error.message}</td>
              </tr>
            )}
            {!isLoading && !error && data?.length === 0 && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={8}>
                  {hasActiveFilter ? "Žádná kampaň neodpovídá filtru." : "Zatím žádné kampaně."}
                </td>
              </tr>
            )}
            {data?.map((c) => (
              <tr key={c.id} data-testid={`campaign-row-${c.id}`}>
                {/* PROMO-3A6B: detail/edit stránka teď existuje (/campaigns/[id]). */}
                <td className="px-4 py-3 font-medium text-gray-800">
                  <Link href={`/campaigns/${c.id}`} className="text-brand-600 hover:underline">
                    {c.name}
                  </Link>
                </td>
                <td className="px-4 py-3"><StatusBadge status={c.derived_status} /></td>
                <td className="px-4 py-3 text-xs text-gray-600">{formatDateTime(c.starts_at)}</td>
                <td className="px-4 py-3 text-xs text-gray-600">{formatDateTime(c.ends_at)}</td>
                {/* GET /api/promotions/campaigns (list) vrací jen store_count/
                    item_count, ne jména prodejen/produktů — ta jsou až
                    v CampaignDetailOut, který tahle read-only list fáze
                    nenačítá (zadání: "pokud pole backend list neposkytuje,
                    nevymýšlej data"). */}
                <td className="px-4 py-3 text-xs text-gray-600">{c.store_count}</td>
                <td className="px-4 py-3 text-xs text-gray-600">{c.item_count}</td>
                <td className="px-4 py-3 text-xs text-gray-600">{BACKGROUND_LABELS[c.background] || c.background}</td>
                <td className="px-4 py-3 text-xs text-gray-600">{c.template_name || "Automaticky"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <nav className="mt-3 flex flex-wrap items-center gap-3 text-sm text-gray-600" aria-label="Stránkování kampaní">
        <button
          type="button"
          onClick={() => setOffset(Math.max(0, currentOffset - PAGE_SIZE))}
          disabled={currentOffset === 0}
          aria-label="Předchozí stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          ← Předchozí
        </button>
        <span data-testid="campaigns-page-range" aria-live="polite">
          {pageStart}–{pageEnd}
        </span>
        <button
          type="button"
          onClick={() => setOffset(currentOffset + PAGE_SIZE)}
          disabled={!hasNextPage}
          aria-label="Další stránka"
          className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
        >
          Další →
        </button>
      </nav>
    </AppShell>
  );
}
