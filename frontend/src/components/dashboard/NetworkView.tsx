"use client";

// 8A-2B-9B — POHLED SÍTĚ (TENANT_ADMIN / SUPER_ADMIN: celý tenant). Blok sítě (zdravé / degradované / offline),
// seskupení Region / Město / Vše, „Jen výjimky“ (výchozí zapnuto) a proklik region -> prodejny -> detail -> ESL.
import Link from "next/link";
import { DashboardGroup, DashboardGroupBy, DashboardOverview } from "@/lib/storeSummary";
import { EslLine, EventsSection, KpiCards } from "./shared";
import StoresTable from "./StoresTable";

function StoreStat({ label, value, tone, href, testId }: { label: string; value: number; tone?: string; href: string; testId: string }) {
  return (
    <Link href={href} data-testid={testId} className="flex items-baseline gap-2 rounded-lg px-3 py-2 transition-colors hover:bg-gray-50">
      <span className={`text-2xl font-semibold ${tone || "text-gray-900"}`}>{value}</span>
      <span className="text-sm text-gray-500">{label}</span>
    </Link>
  );
}

const GROUP_LABELS: Record<DashboardGroupBy, string> = { region: "Region", city: "Město", none: "Vše" };

function Cell({ value, tone }: { value: number; tone?: string }) {
  return <td className={`px-4 py-2 text-right ${value === 0 ? "text-gray-300" : tone ?? "text-gray-900"}`}>{value}</td>;
}

function NetworkBlock({ data }: { data: DashboardOverview }) {
  const stores = data.stores;
  return (
    <section data-testid="store-overview" aria-label="Stav prodejen" className="mb-6 rounded-xl border border-gray-200 bg-white p-4">
      <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
        <h2 className="px-3 text-sm font-semibold text-gray-700">Prodejny</h2>
        <Link
          href="/store-status"
          data-testid="store-overview-exceptions"
          className={`rounded-md px-3 py-1 text-sm font-medium ${
            stores.exceptions > 0 ? "bg-red-50 text-red-700 hover:bg-red-100" : "text-gray-500 hover:bg-gray-50"
          }`}
        >
          {stores.exceptions > 0 ? `Vyžaduje pozornost: ${stores.exceptions}` : "Žádná prodejna nevyžaduje pozornost"}
        </Link>
      </div>
      <div className="flex flex-wrap gap-x-4 gap-y-1">
        <StoreStat label="prodejen" value={stores.total} href="/store-status?all=1" testId="store-overview-total" />
        <StoreStat label="v pořádku" value={stores.healthy} tone="text-green-600" href="/store-status?health=ONLINE" testId="store-overview-healthy" />
        <StoreStat
          label="degradované" value={stores.degraded} tone={stores.degraded > 0 ? "text-amber-600" : "text-gray-400"}
          href="/store-status?health=DEGRADED" testId="store-overview-degraded"
        />
        <StoreStat
          label="offline" value={stores.offline} tone={stores.offline > 0 ? "text-red-600" : "text-gray-400"}
          href="/store-status?health=OFFLINE" testId="store-overview-offline"
        />
        {stores.unknown > 0 && (
          <StoreStat label="bez známého stavu" value={stores.unknown} tone="text-gray-500" href="/store-status?health=UNKNOWN" testId="store-overview-unknown" />
        )}
        {/* 8A-2B-11: prodejny mimo ostrý provoz — na cenovky se v nich nic neodesílá. */}
        {(stores.shadow ?? 0) > 0 && (
          <StoreStat label="ve stínovém režimu" value={stores.shadow ?? 0} tone="text-indigo-600" href="/store-status?mode=SHADOW" testId="store-overview-shadow" />
        )}
        {(stores.paused ?? 0) > 0 && (
          <StoreStat label="pozastavené" value={stores.paused ?? 0} tone="text-gray-600" href="/store-status?mode=PAUSED" testId="store-overview-paused" />
        )}
      </div>
      <div className="mt-2 border-t border-gray-100 px-3 pt-3"><EslLine esl={data.esl} counters={data.counters} /></div>
    </section>
  );
}

function GroupsTable({
  groups, groupBy, exceptionsOnly,
}: { groups: DashboardGroup[]; groupBy: DashboardGroupBy; exceptionsOnly: boolean }) {
  // Proklik skupiny -> seznam prodejen se stejným filtrem (a stejným „Jen výjimky“).
  const groupHref = (group: DashboardGroup) =>
    `/store-status?${new URLSearchParams({ [groupBy]: group.key, ...(exceptionsOnly ? {} : { all: "1" }) }).toString()}`;
  return (
    <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
      <table className="w-full text-sm" data-testid="network-groups-table">
        <thead className="bg-gray-50 text-left text-xs text-gray-500">
          <tr>
            <th className="px-4 py-2">{GROUP_LABELS[groupBy]}</th>
            <th className="px-4 py-2 text-right">Prodejen</th>
            <th className="px-4 py-2 text-right">Vyžaduje pozornost</th>
            <th className="px-4 py-2 text-right">Offline</th>
            <th className="px-4 py-2 text-right">Degradované</th>
            <th className="px-4 py-2 text-right">ESL</th>
            <th className="px-4 py-2 text-right">Selhalo</th>
            <th className="px-4 py-2 text-right">Incidenty</th>
          </tr>
        </thead>
        <tbody>
          {groups.length === 0 && (
            <tr>
              <td colSpan={8} className="px-4 py-6 text-center text-gray-400" data-testid="network-groups-empty">
                {exceptionsOnly ? "Žádná skupina nevyžaduje pozornost." : "Žádné prodejny."}
              </td>
            </tr>
          )}
          {groups.map((group) => (
            <tr key={group.key} className="border-t border-gray-100" data-testid={`network-group-${group.label}`}>
              <td className="px-4 py-2">
                <Link href={groupHref(group)} className="font-medium text-brand-700 hover:underline">{group.label}</Link>
              </td>
              <Cell value={group.stores.total} />
              <Cell value={group.stores.exceptions} tone="font-medium text-red-600" />
              <Cell value={group.stores.offline} tone="font-medium text-red-600" />
              <Cell value={group.stores.degraded} tone="font-medium text-amber-600" />
              <Cell value={group.esl.total} />
              <Cell value={group.esl.failed} tone="font-medium text-red-600" />
              <Cell value={group.open_incidents} tone="font-medium text-red-600" />
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default function NetworkView({
  data, groupBy, onGroupBy, exceptionsOnly, onExceptionsOnly,
}: {
  data: DashboardOverview; groupBy: DashboardGroupBy; onGroupBy: (value: DashboardGroupBy) => void;
  exceptionsOnly: boolean; onExceptionsOnly: (value: boolean) => void;
}) {
  const groups = exceptionsOnly ? data.groups.filter((group) => group.stores.exceptions > 0) : data.groups;
  return (
    <div data-testid="dashboard-network">
      <NetworkBlock data={data} />

      <section className="mb-8" data-testid="network-groups" aria-label="Seskupení prodejen">
        <div className="mb-3 flex flex-wrap items-center gap-4">
          <div className="flex gap-1" role="group" aria-label="Seskupit podle">
            {(Object.keys(GROUP_LABELS) as DashboardGroupBy[]).map((value) => (
              <button
                key={value} type="button" onClick={() => onGroupBy(value)} aria-pressed={groupBy === value}
                data-testid={`group-by-${value}`}
                className={`rounded-md border px-3 py-1 text-sm ${
                  groupBy === value ? "border-brand-500 bg-brand-50 text-brand-700" : "border-gray-300 bg-white text-gray-600 hover:bg-gray-100"
                }`}
              >
                {GROUP_LABELS[value]}
              </button>
            ))}
          </div>
          <label className="flex items-center gap-2 text-sm font-medium text-gray-800">
            <input
              type="checkbox" checked={exceptionsOnly} onChange={(e) => onExceptionsOnly(e.target.checked)}
              className="h-4 w-4 rounded border-gray-300"
            />
            Jen výjimky
          </label>
        </div>
        {groupBy === "none" ? (
          <StoresTable
            exceptionsOnly={exceptionsOnly} limit={50} testId="network-stores"
            moreHref={exceptionsOnly ? "/store-status" : "/store-status?all=1"}
          />
        ) : data.group_by === groupBy ? (
          <GroupsTable groups={groups} groupBy={groupBy} exceptionsOnly={exceptionsOnly} />
        ) : (
          <p className="text-sm text-gray-500">Načítám…</p>
        )}
      </section>

      <KpiCards data={data} />
      <EventsSection />
    </div>
  );
}
