"use client";

import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import { AuditLogEntry, AuditLogPage } from "@/types";

const fetcher = (path: string) => apiFetch<AuditLogPage>(path);

const PAGE_SIZE = 50;

export default function AuditPage() {
  const [action, setAction] = useState("");
  const [source, setSource] = useState("");
  const [category, setCategory] = useState("");
  const [selected, setSelected] = useState<AuditLogEntry | null>(null);
  // PERF-2D: keyset stránkování (GET /api/audit/page). cursors[i] = cursor stránky i (0 = nejnovější);
  // "Starší" přidá next_cursor aktuální stránky, "Novější" se vrátí o stránku zpět. Cena stránky
  // nezávisí na hloubce historie. Skok na libovolné číslo stránky keyset neumožňuje (dřívější UI
  // stránkování nemělo vůbec — zobrazovalo jen prvních 100 záznamů).
  const [cursors, setCursors] = useState<(string | null)[]>([null]);

  // Změna filtru vrací na první (nejnovější) stránku — v tomtéž renderu, bez requestu se starým cursorem.
  const filterKey = [action, source, category].join("|");
  const [appliedFilterKey, setAppliedFilterKey] = useState(filterKey);
  if (appliedFilterKey !== filterKey) {
    setAppliedFilterKey(filterKey);
    setCursors([null]);
  }
  const pageIndex = cursors.length - 1;
  const cursor = cursors[pageIndex];

  const params = new URLSearchParams({ limit: String(PAGE_SIZE) });
  if (action) params.set("action", action);
  if (source) params.set("source", source);
  if (category) params.set("category", category);
  if (cursor) params.set("cursor", cursor);

  const { data, isLoading, error } = useSWR(`/api/audit/page?${params.toString()}`, fetcher, {
    keepPreviousData: true,
  });
  const items = data?.items ?? [];
  const nextCursor = data?.next_cursor ?? null;

  return (
    <AppShell>
      <div className="mb-6 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Audit log</h1>
        <div className="flex gap-2">
          <select
            value={category}
            onChange={(e) => setCategory(e.target.value)}
            aria-label="Filtr kategorie"
            data-testid="audit-category"
            className="rounded-lg border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Všechny kategorie</option>
            <option value="SECURITY">Bezpečnostní události</option>
            <option value="AUDIT">Běžný audit</option>
          </select>
          <select
            value={action}
            onChange={(e) => setAction(e.target.value)}
            aria-label="Filtr akce"
            className="rounded-lg border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Všechny akce</option>
            <option value="PRICE_CHANGED">PRICE_CHANGED</option>
            <option value="ESL_ASSIGNED">ESL_ASSIGNED</option>
            <option value="ESL_UPDATE_SUCCEEDED">ESL_UPDATE_SUCCEEDED</option>
            <option value="ESL_UPDATE_FAILED">ESL_UPDATE_FAILED</option>
            <option value="LOGIN">LOGIN</option>
          </select>
          <select
            value={source}
            onChange={(e) => setSource(e.target.value)}
            aria-label="Filtr zdroje"
            className="rounded-lg border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Všechny zdroje</option>
            <option value="MANUAL">MANUAL</option>
            <option value="ERP">ERP</option>
            <option value="SYSTEM">SYSTEM</option>
            <option value="API">API</option>
          </select>
        </div>
      </div>

      <div className="grid grid-cols-3 gap-6">
        <div className="col-span-2">
          <div className="max-h-[70vh] overflow-auto rounded-xl border border-gray-200 bg-white">
            <table className="w-full text-sm">
              <thead className="sticky top-0 z-10 bg-gray-50 text-left text-xs uppercase text-gray-500 shadow-sm">
                <tr>
                  <th className="px-4 py-3">Čas</th>
                  <th className="px-4 py-3">Uživatel</th>
                  <th className="px-4 py-3">Akce</th>
                  <th className="px-4 py-3">Zdroj</th>
                  <th className="px-4 py-3">Výsledek</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-gray-100">
                {isLoading && !data && (
                  <tr>
                    <td className="px-4 py-4 text-gray-400" colSpan={5}>Načítám…</td>
                  </tr>
                )}
                {error && (
                  <tr>
                    <td className="px-4 py-4 text-red-600" colSpan={5}>
                      {error instanceof Error ? error.message : "Audit log se nepodařilo načíst."}
                    </td>
                  </tr>
                )}
                {!isLoading && !error && data && items.length === 0 && (
                  <tr>
                    <td className="px-4 py-4 text-gray-400" colSpan={5}>Žádné záznamy neodpovídají filtru.</td>
                  </tr>
                )}
                {items.map((entry) => (
                  <tr
                    key={entry.id}
                    data-testid={`audit-row-${entry.id}`}
                    onClick={() => setSelected(entry)}
                    className="cursor-pointer hover:bg-gray-50"
                  >
                    <td className="px-4 py-3 text-xs text-gray-500">
                      {new Date(entry.timestamp).toLocaleString("cs-CZ")}
                    </td>
                    <td className="px-4 py-3">{entry.user || "systém"}</td>
                    <td className="px-4 py-3 font-mono text-xs" data-category={entry.category ?? "AUDIT"}>
                      {entry.category === "SECURITY" && (
                        <span className="mr-2 rounded-full bg-indigo-100 px-2 py-0.5 font-sans text-[11px] font-medium text-indigo-700">bezpečnost</span>
                      )}
                      {entry.category === "SECURITY" ? entry.event_code ?? entry.action : entry.action}
                    </td>
                    <td className="px-4 py-3 text-xs text-gray-500">{entry.source}</td>
                    <td className="px-4 py-3">
                      <span className={entry.success ? "text-green-600" : "text-red-600"}>
                        {entry.success ? "OK" : "CHYBA"}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <nav className="mt-3 flex flex-wrap items-center gap-3 text-sm text-gray-600" aria-label="Stránkování auditu">
            <button
              type="button"
              onClick={() => setCursors((c) => (c.length > 1 ? c.slice(0, -1) : c))}
              disabled={pageIndex === 0}
              aria-label="Novější záznamy"
              className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
            >
              ← Novější
            </button>
            <span data-testid="audit-page-index" aria-live="polite">
              Stránka {pageIndex + 1}
            </span>
            <button
              type="button"
              onClick={() => nextCursor && setCursors((c) => [...c, nextCursor])}
              disabled={!nextCursor}
              aria-label="Starší záznamy"
              className="rounded-md border border-gray-300 px-3 py-1 hover:bg-gray-50 disabled:opacity-40"
            >
              Starší →
            </button>
            <span className="ml-auto text-xs text-gray-400">{PAGE_SIZE} záznamů na stránku, nejnovější první</span>
          </nav>
        </div>

        <div className="rounded-xl border border-gray-200 bg-white p-5">
          <h2 className="mb-3 text-sm font-semibold text-gray-700">Detail záznamu</h2>
          {!selected && <p className="text-xs text-gray-400">Klikněte na řádek pro detail.</p>}
          {selected && (
            <pre className="max-h-96 overflow-auto whitespace-pre-wrap break-all text-xs text-gray-700">
              {JSON.stringify(selected, null, 2)}
            </pre>
          )}
        </div>
      </div>
    </AppShell>
  );
}
