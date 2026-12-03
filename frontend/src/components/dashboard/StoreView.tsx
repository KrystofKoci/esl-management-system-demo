"use client";

// 8A-2B-9B — POHLED PRODEJNY (uživatel s jednou prodejnou, nebo admin „zobrazit jako prodejna“).
// Žádný přehled sítě ani seznam prodejen: původní KPI karty jen pro tuto prodejnu, co čeká a proč,
// otevřené incidenty a gatewaye s časem, kdy byly naposledy viděny.
import Link from "next/link";
import useSWR from "swr";
import { apiFetch } from "@/lib/api";
import {
  DISPLAY_STATE_LABELS, DashboardOverview, DashboardScopeStore, HealthBadge, ModeBadge, PRICE_EXCEPTION_LABELS,
  StoreSummaryDetail, SUMMARY_REFRESH_MS, WaitingOperation, describeWaiting, eslHref, formatAgo,
} from "@/lib/storeSummary";
import { EslLine, EventsSection, KpiCards } from "./shared";

interface WaitingDevice {
  id: string;
  hardware_id: string;
  product_name?: string | null;
  display_sync_state?: string;
  last_error?: string | null;
  waiting_operation?: WaitingOperation | null;
}

const WAITING_LIMIT = 25;
const detailFetcher = (path: string) => apiFetch<StoreSummaryDetail>(path);
const waitingFetcher = (path: string) => apiFetch<{ items: WaitingDevice[]; total: number }>(path);

/** Proč zařízení čeká: čekající operace (důvod + termín), jinak chyba zařízení, jinak stav obsahu. */
function reasonOf(device: WaitingDevice, now: number): string {
  if (device.waiting_operation) return describeWaiting(device.waiting_operation, now);
  if (device.last_error) return device.last_error;
  return DISPLAY_STATE_LABELS[device.display_sync_state ?? ""] ?? "—";
}

export default function StoreView({ data, store, now }: { data: DashboardOverview; store: DashboardScopeStore; now: number }) {
  const { data: detail } = useSWR(`/api/stores/${store.id}/summary`, detailFetcher, { refreshInterval: SUMMARY_REFRESH_MS });
  const { data: waiting } = useSWR(
    `/api/esl?store_id=${store.id}&attention=true&with_waiting=true&limit=${WAITING_LIMIT}`,
    waitingFetcher,
    { refreshInterval: SUMMARY_REFRESH_MS },
  );

  return (
    <div data-testid="dashboard-store">
      <section className="mb-6 rounded-xl border border-gray-200 bg-white p-4" aria-label="Prodejna">
        <div className="mb-2 flex flex-wrap items-center gap-3 px-1">
          <h2 className="text-base font-semibold text-gray-900" data-testid="dashboard-store-name">{store.name}</h2>
          {detail && <HealthBadge health={detail.store_health} />}
          {/* 8A-2B-11: režim prodejny je vidět hned u názvu (mimo ostrý provoz se na cenovky nic neodesílá). */}
          {detail && detail.dispatch_mode !== "LIVE" && <ModeBadge mode={detail.dispatch_mode} />}
          <span className="text-sm text-gray-500">{[store.city, store.region].filter(Boolean).join(" · ")}</span>
          <Link href={`/stores/${store.id}`} className="ml-auto text-sm text-brand-700 hover:underline">Detail prodejny</Link>
        </div>
        <div className="px-1"><EslLine esl={data.esl} storeId={store.id} counters={data.counters} /></div>
        {detail?.price_exception && (
          <p role="alert" data-testid="dashboard-store-price-exception" className="mx-1 mt-3 rounded-md border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">
            {PRICE_EXCEPTION_LABELS[detail.price_exception] ?? detail.price_exception}{" "}
            <Link href={`/stores/${store.id}/pos-comparison`} className="font-medium underline">Zobrazit rozdíly</Link>
          </p>
        )}
      </section>

      <KpiCards data={data} storeId={store.id} />

      <section className="mb-8" data-testid="store-waiting" aria-label="Co čeká a proč">
        <div className="mb-3 flex items-baseline justify-between">
          <h2 className="text-sm font-semibold text-gray-700">Co čeká a proč</h2>
          {waiting && waiting.total > 0 && (
            <Link href={eslHref({}, store.id)} className="text-xs text-gray-500 hover:underline" data-testid="store-waiting-total">
              {waiting.total > waiting.items.length ? `zobrazeno ${waiting.items.length} z ${waiting.total}` : `${waiting.total} cenovek`}
            </Link>
          )}
        </div>
        {waiting?.total === 0 && (
          <p className="text-sm text-gray-400" data-testid="store-waiting-empty">Nic nečeká — všechny cenovky ukazují potvrzený obsah.</p>
        )}
        {waiting && waiting.total > 0 && (
          <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
            <table className="w-full text-sm">
              <thead className="bg-gray-50 text-left text-xs text-gray-500">
                <tr>
                  <th className="px-4 py-2">Cenovka</th>
                  <th className="px-4 py-2">Produkt</th>
                  <th className="px-4 py-2">Stav</th>
                  <th className="px-4 py-2">Čekání</th>
                </tr>
              </thead>
              <tbody>
                {waiting.items.map((device) => (
                  <tr key={device.id} className="border-t border-gray-100" data-testid={`store-waiting-row-${device.hardware_id}`}>
                    <td className="px-4 py-2">
                      <Link href={`/esl/${device.id}`} className="font-medium text-brand-700 hover:underline">{device.hardware_id}</Link>
                    </td>
                    <td className="px-4 py-2 text-gray-700">{device.product_name ?? "—"}</td>
                    <td className="px-4 py-2 text-gray-700">
                      {DISPLAY_STATE_LABELS[device.display_sync_state ?? ""] ?? device.display_sync_state}
                    </td>
                    <td className="px-4 py-2 text-gray-600">{reasonOf(device, now)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="mb-8" data-testid="store-gateways" aria-label="Gatewaye">
        <h2 className="mb-3 text-sm font-semibold text-gray-700">Gatewaye</h2>
        {detail?.gateways.length === 0 && <p className="text-sm text-gray-400">Prodejna nemá žádnou gateway.</p>}
        {/* 8A-2B-11 (review 9B): karta se nesmí ořezávat — název i stav se při nedostatku místa ZALOMÍ
            (flex-wrap, min-w-0, break-words) místo přetečení mimo kartu. */}
        <div className="grid gap-3 md:grid-cols-2">
          {detail?.gateways.map((gateway) => (
            <div
              key={gateway.id}
              data-testid="store-gateway-card"
              className="flex min-w-0 flex-wrap items-center justify-between gap-x-4 gap-y-2 rounded-xl border border-gray-200 bg-white px-4 py-3 text-sm"
            >
              <span className="min-w-0 break-words font-medium text-gray-900">{gateway.name}</span>
              <span className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1 text-gray-500">
                <HealthBadge health={gateway.health_status} />
                <span className="min-w-0 break-words">naposledy viděna {formatAgo(gateway.last_seen_at, now)}</span>
              </span>
            </div>
          ))}
        </div>
      </section>

      <EventsSection storeId={store.id} title="Otevřené incidenty prodejny" />
    </div>
  );
}
