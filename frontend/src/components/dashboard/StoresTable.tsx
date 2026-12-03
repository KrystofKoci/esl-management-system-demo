"use client";

// 8A-2B-9B: tabulka prodejen „od nejhorší“ (řadí backend: offline -> degradované -> s incidenty -> se selháním).
// Čte GET /api/stores/summary ve store scope uživatele; proklik vede na detail prodejny, čísla na seznam ESL.
import Link from "next/link";
import useSWR from "swr";
import { apiFetch } from "@/lib/api";
import { HealthBadge, ModeBadge, StoreSummaryPage, SUMMARY_REFRESH_MS, eslHref } from "@/lib/storeSummary";

const fetcher = (path: string) => apiFetch<StoreSummaryPage>(path);

function Count({ value, href, tone }: { value: number; href: string; tone?: string }) {
  if (value === 0) return <span className="text-gray-300">0</span>;
  return <Link href={href} className={`font-medium hover:underline ${tone ?? "text-gray-900"}`}>{value}</Link>;
}

export default function StoresTable({
  exceptionsOnly = false, limit = 200, testId = "dashboard-stores", moreHref,
}: {
  exceptionsOnly?: boolean; limit?: number; testId?: string; moreHref?: string;
}) {
  const params = new URLSearchParams({ limit: String(limit) });
  if (exceptionsOnly) params.set("exceptions_only", "true");
  const { data, error } = useSWR(`/api/stores/summary?${params.toString()}`, fetcher, {
    refreshInterval: SUMMARY_REFRESH_MS, keepPreviousData: true,
  });
  if (error) return <p className="text-sm text-red-600">Nepodařilo se načíst prodejny.</p>;
  if (!data) return <p className="text-sm text-gray-500">Načítám…</p>;
  return (
    <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white" data-testid={testId}>
      <table className="w-full text-sm">
        <thead className="bg-gray-50 text-left text-xs text-gray-500">
          <tr>
            <th className="px-4 py-2">Prodejna</th>
            <th className="px-4 py-2">Stav</th>
            <th className="px-4 py-2">Režim</th>
            <th className="px-4 py-2 text-right">ESL</th>
            <th className="px-4 py-2 text-right">Čeká</th>
            <th className="px-4 py-2 text-right">Selhalo</th>
            <th className="px-4 py-2 text-right">Za offline gateway</th>
            <th className="px-4 py-2 text-right">Incidenty</th>
            <th className="px-4 py-2 text-right">Rozdíly cen</th>
            <th className="px-4 py-2 text-right">Gatewaye</th>
          </tr>
        </thead>
        <tbody>
          {data.items.length === 0 && (
            <tr>
              <td colSpan={10} className="px-4 py-6 text-center text-gray-400" data-testid={`${testId}-empty`}>
                {exceptionsOnly ? "Žádná prodejna nevyžaduje pozornost." : "Žádné prodejny."}
              </td>
            </tr>
          )}
          {data.items.map((store) => (
            <tr
              key={store.store_id}
              className="border-t border-gray-100"
              data-testid={`${testId}-row-${store.store_name}`}
              data-exception={store.is_exception ? "true" : "false"}
            >
              <td className="px-4 py-2">
                <Link href={`/stores/${store.store_id}`} className="font-medium text-brand-700 hover:underline">{store.store_name}</Link>
                <span className="ml-2 text-xs text-gray-400">{[store.city, store.region].filter(Boolean).join(" · ")}</span>
              </td>
              <td className="px-4 py-2"><HealthBadge health={store.store_health} /></td>
              <td className="px-4 py-2"><ModeBadge mode={store.dispatch_mode} /></td>
              <td className="px-4 py-2 text-right"><Count value={store.device_total} href={eslHref({}, store.store_id)} /></td>
              <td className="px-4 py-2 text-right">
                <Count value={store.device_pending} href={eslHref({ display_sync_state: "PENDING" }, store.store_id)} />
              </td>
              <td className="px-4 py-2 text-right">
                <Count value={store.device_failed} tone="text-red-600" href={eslHref({ display_sync_state: "FAILED" }, store.store_id)} />
              </td>
              <td className="px-4 py-2 text-right">
                <Count value={store.device_unreachable} tone="text-amber-600" href={eslHref({ unreachable: "true" }, store.store_id)} />
              </td>
              <td className="px-4 py-2 text-right">
                <Count value={store.open_incidents} tone="text-red-600" href={`/stores/${store.store_id}`} />
              </td>
              <td className="px-4 py-2 text-right">
                <Count
                  value={(store.price_mismatch_count ?? 0) + (store.shelf_pos_mismatch_count ?? 0)}
                  tone={store.price_exception ? "text-red-600" : "text-amber-600"}
                  href={`/stores/${store.store_id}/pos-comparison`}
                />
              </td>
              <td className="px-4 py-2 text-right text-gray-600">{store.gateways_online}/{store.gateways_total}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {moreHref && data.total > data.items.length && (
        <div className="border-t border-gray-100 px-4 py-2 text-right text-xs">
          <Link href={moreHref} className="text-brand-700 hover:underline">Zobrazit všech {data.total} prodejen</Link>
        </div>
      )}
    </div>
  );
}
