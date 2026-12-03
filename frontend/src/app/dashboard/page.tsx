"use client";

import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import { Suspense, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import AreaView from "@/components/dashboard/AreaView";
import NetworkView from "@/components/dashboard/NetworkView";
import StoreView from "@/components/dashboard/StoreView";
import { ApiError, apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { DashboardGroupBy, DashboardOverview, Freshness, SUMMARY_REFRESH_MS, useNow } from "@/lib/storeSummary";
import { Store } from "@/types";

// 8A-2B-9: přehled se čte z persisted souhrnů prodejen (GET /api/dashboard/overview) — žádný COUNT nad
// zařízeními na každé načtení.
// 8A-2B-9B: TŘI POHLEDY podle rozsahu uživatele (mód určuje backend z existujícího store scope):
//   STORE   1 prodejna        -> KPI karty jen pro ni, co čeká a proč, incidenty, gatewaye
//   AREA    2+ prodejen       -> součty za oblast + vlastní prodejny od nejhorší
//   NETWORK celý tenant       -> blok sítě, seskupení Region / Město / Vše, „Jen výjimky“
//   EMPTY   žádná prodejna    -> srozumitelná hláška, ne chyba
// Správce si může pohled zúžit na jednu prodejnu (?as_store=<id>, „zobrazit jako prodejna“) — jen čtení.
const overviewFetcher = (path: string) => apiFetch<DashboardOverview>(path);
const storesFetcher = (path: string) => apiFetch<Store[]>(path);

function DashboardContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const { isAdmin } = useCurrentUser();
  const asStore = isAdmin ? searchParams.get("as_store") : null;
  const [groupBy, setGroupBy] = useState<DashboardGroupBy>("region");
  const [exceptionsOnly, setExceptionsOnly] = useState(true);
  const now = useNow();

  const params = new URLSearchParams();
  if (asStore) params.set("as_store", asStore);
  else if (isAdmin && groupBy !== "none") params.set("group_by", groupBy);
  const query = params.toString();
  const { data, isLoading, error } = useSWR(`/api/dashboard/overview${query ? `?${query}` : ""}`, overviewFetcher, {
    refreshInterval: SUMMARY_REFRESH_MS, keepPreviousData: true,
  });
  // Seznam prodejen pro „zobrazit jako“ potřebuje jen správce (ostatní role parametr použít nesmí).
  const { data: allStores } = useSWR(isAdmin ? "/api/stores" : null, storesFetcher);

  const viewingAs = data?.scope.viewing_as ?? null;
  const store = data?.mode === "STORE" ? data.scope.stores?.[0] : undefined;
  const notFound = error instanceof ApiError && error.status === 404 && !!asStore;

  return (
    <AppShell>
      <div className="mb-6 flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-lg font-semibold">Dashboard</h1>
        <div className="flex flex-wrap items-center gap-3">
          {isAdmin && allStores && (
            <label className="flex items-center gap-2 text-sm text-gray-600">
              Zobrazit jako prodejna
              <select
                aria-label="Zobrazit jako prodejna"
                data-testid="view-as-store"
                value={asStore ?? ""}
                onChange={(e) => router.push(e.target.value ? `/dashboard?as_store=${e.target.value}` : "/dashboard")}
                className="rounded-md border border-gray-300 bg-white px-2 py-1 text-sm"
              >
                <option value="">— celá síť —</option>
                {allStores.map((s) => <option key={s.id} value={s.id}>{s.name}</option>)}
              </select>
            </label>
          )}
          <Freshness value={data} now={now} />
        </div>
      </div>

      {viewingAs && store && (
        <p data-testid="view-as-banner" className="mb-4 flex flex-wrap items-center gap-3 rounded-lg border border-brand-200 bg-brand-50 px-4 py-2 text-sm text-brand-700">
          <span>Zobrazujete dashboard jako prodejna <span className="font-semibold">{store.name}</span> (jen pro čtení).</span>
          <Link href="/dashboard" className="font-medium underline">Zpět na celou síť</Link>
        </p>
      )}

      {isLoading && !data && <p className="text-sm text-gray-500">Načítám…</p>}
      {notFound && <p className="text-sm text-red-600" data-testid="view-as-not-found">Prodejna nebyla nalezena.</p>}
      {error && !notFound && <p className="text-sm text-red-600">Nepodařilo se načíst přehled.</p>}

      {data?.mode === "EMPTY" && (
        <div data-testid="dashboard-empty" className="rounded-xl border border-gray-200 bg-white px-6 py-10 text-center">
          <p className="text-base font-medium text-gray-800">Nemáte přiřazenou žádnou prodejnu</p>
          <p className="mt-1 text-sm text-gray-500">Požádejte správce, aby vám prodejnu přiřadil. Do té doby tu není co zobrazit.</p>
        </div>
      )}
      {data?.mode === "STORE" && store && <StoreView data={data} store={store} now={now} />}
      {data?.mode === "AREA" && <AreaView data={data} />}
      {data?.mode === "NETWORK" && (
        <NetworkView
          data={data} groupBy={groupBy} onGroupBy={setGroupBy}
          exceptionsOnly={exceptionsOnly} onExceptionsOnly={setExceptionsOnly}
        />
      )}
    </AppShell>
  );
}

export default function DashboardPage() {
  return (
    <Suspense fallback={null}>
      <DashboardContent />
    </Suspense>
  );
}
