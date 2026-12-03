"use client";

import Link from "next/link";
import useSWR from "swr";
import { apiFetch } from "@/lib/api";
import { ComplianceLine } from "@/components/dashboard/shared";
import {
  Freshness, HealthBadge, PRICE_EXCEPTION_LABELS, StoreSummaryDetail, SUMMARY_REFRESH_MS, WaitingOperation, describeWaiting,
  eslHref, formatAgo, useNow,
} from "@/lib/storeSummary";

interface OperationRow extends WaitingOperation {
  device_id: string;
}

interface OperationPage {
  items: OperationRow[];
  total: number;
}

const summaryFetcher = (path: string) => apiFetch<StoreSummaryDetail>(path);
const operationsFetcher = (path: string) => apiFetch<OperationPage>(path);
const WAITING_LIMIT = 20;

const SEVERITY_STYLE: Record<string, string> = {
  CRITICAL: "border-red-200 bg-red-50 text-red-700",
  WARNING: "border-amber-200 bg-amber-50 text-amber-700",
  INFO: "border-gray-200 bg-gray-50 text-gray-600",
};

function Counter({ label, value, href, tone }: { label: string; value: number; href: string; tone?: string }) {
  return (
    <Link
      href={href}
      data-testid={`store-counter-${label}`}
      className="block rounded-lg border border-gray-200 bg-white px-4 py-3 transition-all hover:border-gray-300 hover:shadow-sm"
    >
      <div className="text-xs text-gray-500">{label}</div>
      <div className={`mt-0.5 text-xl font-semibold ${value > 0 && tone ? tone : "text-gray-900"}`}>{value}</div>
    </Link>
  );
}

/**
 * 8A-2B-9: provozní souhrn prodejny — čísla z persisted souhrnu (GET /api/stores/{id}/summary), gateway s health
 * a posledním kontaktem, otevřené incidenty a operace, které čekají (proč a do kdy). Každé číslo vede na seznam
 * ESL se stejným filtrem, jaký ho sčítá. Obnova jednou za 30 s; stáří souhrnu je vždy vidět.
 */
export default function StoreSummaryPanel({ storeId }: { storeId: string }) {
  const { data, error } = useSWR(`/api/stores/${storeId}/summary`, summaryFetcher, {
    refreshInterval: SUMMARY_REFRESH_MS,
    shouldRetryOnError: false,
  });
  // Čekající operace se načítají jen tehdy, když souhrn říká, že nějaké jsou.
  const hasWaiting = !!data && (data.device_backoff > 0 || data.waiting_connectivity_ops > 0);
  const { data: waiting } = useSWR(
    hasWaiting ? `/api/hardware-operations?store_id=${storeId}&in_backoff=true&limit=${WAITING_LIMIT}` : null,
    operationsFetcher,
    { refreshInterval: SUMMARY_REFRESH_MS },
  );
  const now = useNow();

  if (error) {
    return (
      <p role="alert" className="mb-6 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">
        Provozní souhrn prodejny se nepodařilo načíst.
      </p>
    );
  }
  if (!data) return <p className="mb-6 text-sm text-gray-400">Načítám provozní souhrn…</p>;

  const link = (filter: Record<string, string> = {}) => eslHref(filter, storeId);

  return (
    <section data-testid="store-summary" aria-label="Provozní souhrn prodejny" className="mb-8">
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <h2 className="text-sm font-semibold text-gray-700">Provozní stav</h2>
        <HealthBadge health={data.store_health} />
        <span className="text-xs text-gray-500">
          Gateway online: {data.gateways_online} / {data.gateways_total}
        </span>
        <span className="ml-auto"><Freshness value={{ ...data, stale: data.stale }} now={now} /></span>
      </div>

      <div className="grid grid-cols-2 gap-3 md:grid-cols-4 lg:grid-cols-7">
        <Counter label="ESL celkem" value={data.device_total} href={link()} />
        <Counter label="Potvrzeno" value={data.device_in_sync} href={link({ display_sync_state: "IN_SYNC" })} />
        <Counter label="Čeká na doručení" value={data.device_pending} href={link({ display_sync_state: "PENDING" })} />
        <Counter label="Nepotvrzeno" value={data.device_unconfirmed} tone="text-amber-600" href={link({ display_sync_state: "UNCONFIRMED" })} />
        <Counter label="Selhalo" value={data.device_failed} tone="text-red-600" href={link({ display_sync_state: "FAILED" })} />
        <Counter label="Čeká na další pokus" value={data.device_backoff} tone="text-amber-600" href={link({ backoff: "true" })} />
        <Counter label="Za offline gateway" value={data.device_unreachable} tone="text-amber-600" href={link({ unreachable: "true" })} />
        <Counter label="Offline" value={data.device_offline} href={link({ status: "OFFLINE" })} />
        <Counter label="Low battery" value={data.device_low_battery} tone="text-amber-600" href={link({ status: "LOW_BATTERY" })} />
        <Counter label="Jiný obsah na displeji" value={data.device_drift} tone="text-red-600" href={link({ display_sync_state: "DRIFT" })} />
        {/* 8A-2B-11: otevřené rozdíly z porovnání s pokladnou — vedou na stránku porovnání se stejným filtrem. */}
        <Counter
          label="Cena jinak než pokladna" value={data.price_mismatch_count ?? 0} tone="text-amber-600"
          href={`/stores/${storeId}/pos-comparison`}
        />
        <Counter
          label="Regál jinak než pokladna" value={data.shelf_pos_mismatch_count ?? 0} tone="text-red-600"
          href={`/stores/${storeId}/pos-comparison`}
        />
      </div>
      {/* 8A-2B-11B: cenovky s výjimkou zákonných náležitostí (jen když nějaké jsou). */}
      <ComplianceLine counters={data} storeId={storeId} />
      {data.price_exception && (
        <p role="alert" data-testid="store-price-exception" className="mt-3 rounded-md border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">
          {PRICE_EXCEPTION_LABELS[data.price_exception] ?? data.price_exception}{" "}
          <Link href={`/stores/${storeId}/pos-comparison`} className="font-medium underline">Zobrazit rozdíly</Link>
        </p>
      )}
      <p className="mt-2 text-xs text-gray-500">
        Nejstarší nedoručená změna: {formatAgo(data.oldest_pending_at, now)} · poslední potvrzený obsah:{" "}
        {formatAgo(data.last_confirmed_update_at, now)}
      </p>

      <h3 className="mb-2 mt-5 text-xs font-semibold uppercase text-gray-500">Gateway</h3>
      <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm" data-testid="store-summary-gateways">
          <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
            <tr>
              <th className="px-4 py-2">Název</th>
              <th className="px-4 py-2">Stav</th>
              <th className="px-4 py-2">Naposledy viděna</th>
              <th className="px-4 py-2">Stav od</th>
              <th className="px-4 py-2">Incident</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {data.gateways.length === 0 && (
              <tr>
                <td colSpan={5} className="px-4 py-3 text-gray-400">Prodejna nemá žádnou gateway.</td>
              </tr>
            )}
            {data.gateways.map((g) => (
              <tr key={g.id}>
                <td className="px-4 py-2 font-medium text-gray-800">{g.name}</td>
                <td className="px-4 py-2">
                  {g.lifecycle_status === "ACTIVE"
                    ? <HealthBadge health={g.health_status} />
                    : <span className="text-xs text-gray-400">{g.lifecycle_status}</span>}
                </td>
                <td className="px-4 py-2 text-gray-600">{formatAgo(g.last_seen_at, now)}</td>
                <td className="px-4 py-2 text-gray-600">{formatAgo(g.health_changed_at, now)}</td>
                <td className="px-4 py-2 text-gray-600">{g.open_incident_id ? "otevřený" : "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <h3 id="incidents" className="mb-2 mt-5 text-xs font-semibold uppercase text-gray-500">
        Otevřené incidenty ({data.open_incidents})
      </h3>
      <div className="space-y-2" data-testid="store-summary-incidents">
        {data.incidents.length === 0 && <p className="text-sm text-gray-400">Žádné otevřené incidenty.</p>}
        {data.incidents.map((e) => (
          <div key={e.id} className={`rounded-lg border px-4 py-2 text-sm ${SEVERITY_STYLE[e.severity] || SEVERITY_STYLE.INFO}`}>
            <span className="mr-2 font-medium">{e.event_type}</span>
            <span>{e.message}</span>
            <span className="ml-2 text-xs opacity-70">{new Date(e.timestamp).toLocaleString("cs-CZ")}</span>
          </div>
        ))}
      </div>

      {hasWaiting && (
        <>
          <h3 className="mb-2 mt-5 text-xs font-semibold uppercase text-gray-500">
            Čekající operace ({waiting?.total ?? "…"})
          </h3>
          <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
            <table className="w-full text-sm" data-testid="store-summary-waiting">
              <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
                <tr>
                  <th className="px-4 py-2">Zařízení</th>
                  <th className="px-4 py-2">Operace</th>
                  <th className="px-4 py-2">Proč a do kdy čeká</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-gray-100">
                {waiting?.items.map((op) => (
                  <tr key={op.id}>
                    <td className="px-4 py-2">
                      <Link href={`/esl/${op.device_id}`} className="text-brand-600 hover:underline">detail zařízení</Link>
                    </td>
                    <td className="px-4 py-2 text-xs text-gray-600">{op.kind} · {op.status}</td>
                    <td className="px-4 py-2 text-gray-700">{describeWaiting(op, now)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {waiting && waiting.total > waiting.items.length && (
            <p className="mt-1 text-xs text-gray-500">
              Zobrazeno {waiting.items.length} z {waiting.total} —{" "}
              <Link href={link({ backoff: "true" })} className="text-brand-600 hover:underline">zařízení čekající na další pokus</Link>
            </p>
          )}
        </>
      )}
    </section>
  );
}
