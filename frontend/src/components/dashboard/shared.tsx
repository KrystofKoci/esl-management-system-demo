"use client";

// 8A-2B-9B: stavební prvky sdílené třemi pohledy dashboardu (prodejna / oblast / síť). Všechna čísla jsou z
// GET /api/dashboard/overview (persisted souhrn) a každé vede na seznam se stejným filtrem.
import Link from "next/link";
import useSWR from "swr";
import { useState } from "react";
import { ApiError, apiFetch } from "@/lib/api";
import {
  COMPLIANCE_ISSUES, DashboardOverview, StoreSummaryCounters, SummaryBlocks, SUMMARY_REFRESH_MS, eslHref,
} from "@/lib/storeSummary";
import { SystemEventEntry } from "@/types";

export function StatCard({ label, value, tone, href }: { label: string; value: string | number; tone?: string; href?: string }) {
  const content = (
    <div
      className={`rounded-xl border border-gray-200 bg-white p-5 ${
        href ? "cursor-pointer transition-all hover:border-gray-300 hover:shadow-md" : ""
      }`}
    >
      <div className="text-sm text-gray-500">{label}</div>
      <div className={`mt-1 text-2xl font-semibold ${tone || "text-gray-900"}`}>{value}</div>
    </div>
  );
  return href ? <Link href={href} className="block">{content}</Link> : content;
}

/** Původní KPI karty. `storeId` omezí odkazy na jednu prodejnu (pohled prodejny). */
export function KpiCards({ data, storeId }: { data: DashboardOverview; storeId?: string }) {
  const esl = (filter: Record<string, string> = {}) => eslHref(filter, storeId);
  return (
    <div className="mb-8 grid grid-cols-2 gap-4 md:grid-cols-4" data-testid="kpi-cards">
      <StatCard label="Celkem ESL" value={data.esl_total} href={esl()} />
      <StatCard label="Online" value={data.esl_online} tone="text-green-600" href={esl({ status: "ONLINE" })} />
      <StatCard label="Offline" value={data.esl_offline} tone="text-gray-500" href={esl({ status: "OFFLINE" })} />
      <StatCard label="Low battery" value={data.esl_low_battery} tone="text-amber-600" href={esl({ status: "LOW_BATTERY" })} />
      <StatCard label="Chyby" value={data.esl_errors} tone="text-red-600" href={esl({ status: "ERROR" })} />
      <StatCard label="Out of sync" value={data.esl_out_of_sync} tone="text-amber-600" href={esl({ sync_status: "OUT_OF_SYNC" })} />
      <StatCard label="Čekající aktualizace" value={data.pending_updates} href={esl({ pending_update: "true" })} />
      <StatCard
        label="Nevyřešené události"
        value={data.unresolved_events}
        tone={data.unresolved_events > 0 ? "text-red-600" : undefined}
        href="/dashboard#unresolved-events"
      />
      <StatCard
        label="Poslední ERP sync"
        value={data.last_erp_sync ? new Date(data.last_erp_sync).toLocaleString("cs-CZ") : "Nikdy"}
      />
      <StatCard label="Status ERP" value={data.last_erp_sync_status || "—"} />
    </div>
  );
}

/**
 * 8A-2B-11B: výjimky zákonných náležitostí cenovek — čítače souhrnu, každý vede na seznam ESL se stejným filtrem.
 * Bez výjimek (a u tenantů s vypnutými náležitostmi) se nevykreslí nic.
 */
export function ComplianceLine({ counters, storeId }: { counters?: Partial<StoreSummaryCounters>; storeId?: string }) {
  const issues = COMPLIANCE_ISSUES.map((issue) => ({ ...issue, count: Number(counters?.[issue.counter] ?? 0) }))
    .filter((issue) => issue.count > 0);
  if (issues.length === 0) return null;
  return (
    <div className="mt-1 flex flex-wrap gap-x-5 gap-y-1 text-sm text-gray-600" data-testid="compliance-issues">
      <span>Náležitosti cenovek:</span>
      {issues.map((issue) => (
        <Link
          key={issue.code}
          className="hover:underline"
          data-testid={`compliance-issue-${issue.code}`}
          href={eslHref({ compliance_issue: issue.code }, storeId)}
        >
          <span className="font-medium text-amber-600">{issue.count}</span> {issue.label}
        </Link>
      ))}
    </div>
  );
}

/** Řádek „ESL: N celkem · potvrzeno · čeká …“ — stejné texty jako v 8A-2B-9. */
export function EslLine({ esl, storeId, counters }: {
  esl: SummaryBlocks["esl"]; storeId?: string; counters?: Partial<StoreSummaryCounters>;
}) {
  const href = (filter: Record<string, string> = {}) => eslHref(filter, storeId);
  return (
    <>
    <div className="flex flex-wrap gap-x-5 gap-y-1 text-sm text-gray-600">
      <span>
        ESL: <Link className="font-medium text-gray-900 hover:underline" href={href()}>{esl.total}</Link> celkem
      </span>
      <Link className="hover:underline" href={href({ display_sync_state: "IN_SYNC" })}>
        <span className="font-medium text-green-600">{esl.confirmed}</span> potvrzeno
      </Link>
      <Link className="hover:underline" href={href({ display_sync_state: "PENDING" })}>
        <span className="font-medium text-gray-900">{esl.pending}</span> čeká na doručení
      </Link>
      <Link className="hover:underline" href={href({ display_sync_state: "FAILED" })}>
        <span className={`font-medium ${esl.failed > 0 ? "text-red-600" : "text-gray-900"}`}>{esl.failed}</span> selhalo
      </Link>
      <Link className="hover:underline" href={href({ backoff: "true" })}>
        <span className="font-medium text-gray-900">{esl.backoff}</span> čeká na další pokus
      </Link>
      <Link className="hover:underline" href={href({ unreachable: "true" })}>
        <span className={`font-medium ${esl.unreachable > 0 ? "text-amber-600" : "text-gray-900"}`}>{esl.unreachable}</span> za offline gateway
      </Link>
    </div>
    <ComplianceLine counters={counters} storeId={storeId} />
    </>
  );
}

const SEVERITY_STYLE: Record<string, string> = {
  CRITICAL: "border-red-200 bg-red-50 text-red-700",
  WARNING: "border-amber-200 bg-amber-50 text-amber-700",
  INFO: "border-gray-200 bg-gray-50 text-gray-600",
};

const eventsFetcher = async (path: string): Promise<SystemEventEntry[]> => {
  const body = await apiFetch<SystemEventEntry[] | { items: SystemEventEntry[] }>(path);
  return Array.isArray(body) ? body : body.items;
};

/** Otevřené události v rozsahu uživatele; `storeId` (admin „zobrazit jako“) je zúží na jednu prodejnu. */
export function EventsSection({ storeId, title }: { storeId?: string; title?: string }) {
  const path = storeId
    ? `/api/dashboard/events/page?status=open&limit=20&store_id=${storeId}`
    : "/api/dashboard/events?unresolved_only=true&limit=20";
  const { data: events, mutate } = useSWR(path, eventsFetcher, { refreshInterval: SUMMARY_REFRESH_MS });
  const [resolveError, setResolveError] = useState<string | null>(null);

  // RECOVERY-2: 403/404 z API se zobrazí uživateli (dřív nezachycená promise).
  async function resolveEvent(id: string) {
    setResolveError(null);
    try {
      await apiFetch(`/api/dashboard/events/${id}/resolve`, { method: "POST" });
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) {
        setResolveError("Nemáte oprávnění vyřešit tuto událost.");
      } else if (err instanceof ApiError && err.status === 404) {
        setResolveError("Událost už neexistuje.");
      } else {
        setResolveError(err instanceof Error ? err.message : "Událost se nepodařilo vyřešit.");
      }
    } finally {
      mutate();
    }
  }

  return (
    <section id="unresolved-events" data-testid="open-events">
      <h2 className="mb-3 text-sm font-semibold text-gray-700">{title ?? "Provozní stav — otevřené události"}</h2>
      {resolveError && <p role="alert" className="mb-2 text-sm text-red-600">{resolveError}</p>}
      <div className="space-y-2">
        {events?.length === 0 && <p className="text-sm text-gray-400">Žádné nevyřešené události.</p>}
        {events?.map((e) => (
          <div
            key={e.id}
            className={`flex items-center justify-between rounded-lg border px-4 py-2.5 text-sm ${SEVERITY_STYLE[e.severity] || SEVERITY_STYLE.INFO}`}
          >
            <div>
              <span className="mr-2 font-medium">{e.event_type}</span>
              {/* NOTIFY-2: vyčerpání retry je STAV jediného otevřeného UPDATE_FAILED incidentu. */}
              {e.payload?.retry_exhausted === true && (
                <span className="mr-2 rounded bg-purple-100 px-1.5 py-0.5 text-[11px] font-medium text-purple-700">
                  Retry vyčerpány
                </span>
              )}
              <span>{e.message}</span>
              <span className="ml-2 text-xs opacity-70">{new Date(e.timestamp).toLocaleString("cs-CZ")}</span>
            </div>
            {e.can_resolve && (
              <button onClick={() => resolveEvent(e.id)} className="rounded-md border border-current px-2 py-1 text-xs hover:opacity-70">
                Vyřešeno
              </button>
            )}
          </div>
        ))}
      </div>
    </section>
  );
}
