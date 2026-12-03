"use client";

// 8A-2B-9B — POHLED OBLASTI (uživatel s 2+ přiřazenými prodejnami, typicky oblastní vedoucí).
// Nahoře součty za oblast, pod nimi vlastní prodejny od nejhorší s proklikem na detail. Žádný přehled sítě.
import Link from "next/link";
import { DashboardOverview } from "@/lib/storeSummary";
import { EslLine, EventsSection, KpiCards } from "./shared";
import StoresTable from "./StoresTable";

function Total({ label, value, tone, testId }: { label: string; value: number; tone?: string; testId: string }) {
  return (
    <span className="flex items-baseline gap-2 px-3 py-2" data-testid={testId}>
      <span className={`text-2xl font-semibold ${tone || "text-gray-900"}`}>{value}</span>
      <span className="text-sm text-gray-500">{label}</span>
    </span>
  );
}

export default function AreaView({ data }: { data: DashboardOverview }) {
  const stores = data.stores;
  return (
    <div data-testid="dashboard-area">
      <section className="mb-6 rounded-xl border border-gray-200 bg-white p-4" aria-label="Moje oblast" data-testid="area-totals">
        <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
          <h2 className="px-3 text-sm font-semibold text-gray-700">Moje oblast</h2>
          <Link
            href="/store-status"
            className={`rounded-md px-3 py-1 text-sm font-medium ${
              stores.exceptions > 0 ? "bg-red-50 text-red-700 hover:bg-red-100" : "text-gray-500 hover:bg-gray-50"
            }`}
          >
            {stores.exceptions > 0 ? `Vyžaduje pozornost: ${stores.exceptions}` : "Žádná prodejna nevyžaduje pozornost"}
          </Link>
        </div>
        <div className="flex flex-wrap gap-x-4 gap-y-1">
          <Total label="prodejen" value={stores.total} testId="area-total" />
          <Total label="v pořádku" value={stores.healthy} tone="text-green-600" testId="area-healthy" />
          <Total label="degradované" value={stores.degraded} tone={stores.degraded > 0 ? "text-amber-600" : "text-gray-400"} testId="area-degraded" />
          <Total label="offline" value={stores.offline} tone={stores.offline > 0 ? "text-red-600" : "text-gray-400"} testId="area-offline" />
          <Total label="otevřených incidentů" value={data.open_incidents} tone={data.open_incidents > 0 ? "text-red-600" : "text-gray-400"} testId="area-incidents" />
        </div>
        <div className="mt-2 border-t border-gray-100 px-3 pt-3"><EslLine esl={data.esl} counters={data.counters} /></div>
      </section>

      <section className="mb-8">
        <h2 className="mb-3 text-sm font-semibold text-gray-700">Moje prodejny — od nejhorší</h2>
        <StoresTable testId="area-stores" />
      </section>

      <KpiCards data={data} />
      <EventsSection />
    </div>
  );
}
