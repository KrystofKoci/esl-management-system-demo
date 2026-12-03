"use client";

import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";

interface Integration {
  id: string;
  name: string;
  type: "MOCK" | "CSV" | "REST";
  is_active: boolean;
  config: Record<string, string>;
  max_auto_price_change_percent: number;
}

interface SyncRecord {
  id: string;
  started_at: string;
  ended_at: string | null;
  status: "RUNNING" | "SUCCESS" | "FAILED";
  imported_products: number;
  created_products: number;
  updated_products: number;
  price_changes: number;
  errors: number;
  flagged_price_changes: { product_name: string; old_price: number; new_price: number; change_percent: number }[];
  error_details: { error: string }[] | null;
}

const integrationsFetcher = (path: string) => apiFetch<Integration[]>(path);
const syncsFetcher = (path: string) => apiFetch<SyncRecord[]>(path);

export default function IntegrationsPage() {
  // RBAC frontend enforcement (QA audit finding: integrations frontend/backend
  // permission mismatch): stejný existující mechanismus jako admin/users/page.tsx
  // (`isAdmin` z useCurrentUser) — GET /api/integrations vyžaduje INTEGRATION_MANAGE,
  // kterou mají jen SUPER_ADMIN/TENANT_ADMIN (viz app/seed.py::ROLE_PERMISSION_MAP).
  // Fetch se pro ostatní role vůbec nespouští (SWR klíč `null`), takže se 403
  // neopakuje na pozadí donekonečna. Backend zůstává jedinou skutečnou autoritou.
  const { isAdmin, isLoading: meLoading } = useCurrentUser();
  const {
    data: integrations,
    error: integrationsError,
    mutate: mutateIntegrations,
  } = useSWR(isAdmin ? "/api/integrations" : null, integrationsFetcher, { shouldRetryOnError: false });
  const [activeId, setActiveId] = useState<string | null>(null);
  const [syncing, setSyncing] = useState(false);
  const [selectedSync, setSelectedSync] = useState<SyncRecord | null>(null);

  const [newName, setNewName] = useState("Nová integrace");
  const [newType, setNewType] = useState<"MOCK" | "CSV" | "REST">("MOCK");
  const [newThreshold, setNewThreshold] = useState(50);
  const [csvPath, setCsvPath] = useState("");
  const [restUrl, setRestUrl] = useState("");
  const [restApiKey, setRestApiKey] = useState("");

  const { data: syncs, mutate: mutateSyncs } = useSWR(
    activeId ? `/api/integrations/${activeId}/syncs` : null,
    syncsFetcher,
    { refreshInterval: activeId ? 5000 : undefined }
  );

  async function createIntegration() {
    const config: Record<string, string> = {};
    if (newType === "CSV") config.products_csv_path = csvPath;
    if (newType === "REST") {
      config.base_url = restUrl;
      config.api_key = restApiKey;
    }
    const created = await apiFetch<Integration>("/api/integrations", {
      method: "POST",
      body: JSON.stringify({ name: newName, type: newType, config, max_auto_price_change_percent: newThreshold }),
    });
    mutateIntegrations();
    setActiveId(created.id);
  }

  async function triggerSync(id: string) {
    setSyncing(true);
    try {
      await apiFetch(`/api/integrations/${id}/sync`, { method: "POST" });
      mutateSyncs();
    } catch (err) {
      alert(err instanceof Error ? err.message : "Synchronizace selhala");
    } finally {
      setSyncing(false);
    }
  }

  const activeIntegration = integrations?.find((i) => i.id === activeId);

  if (meLoading) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  if (!isAdmin) {
    // Backend by request stejně zamítl 403 (INTEGRATION_MANAGE) — tohle je jen
    // srozumitelná zpráva místo prázdné stránky, kdyby sem neoprávněná role
    // dorazila přímým odkazem (stejný vzor jako admin/users/page.tsx).
    return (
      <AppShell>
        <p className="text-sm text-gray-500">Tato stránka je dostupná pouze administrátorům tenantu.</p>
      </AppShell>
    );
  }

  if (integrationsError) {
    return (
      <AppShell>
        <p className="text-sm text-red-600">{integrationsError.message}</p>
      </AppShell>
    );
  }

  return (
    <AppShell>
      <h1 className="mb-6 text-lg font-semibold">ERP integrace</h1>

      <div className="grid grid-cols-3 gap-6">
        <div className="space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-4">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Existující integrace</h2>
            <ul className="space-y-1">
              {integrations?.map((i) => (
                <li key={i.id}>
                  <button
                    onClick={() => setActiveId(i.id)}
                    className={`block w-full rounded-md px-2 py-1.5 text-left text-sm ${
                      activeId === i.id ? "bg-brand-50 text-brand-700" : "hover:bg-gray-50"
                    }`}
                  >
                    {i.name} <span className="text-xs text-gray-400">({i.type})</span>
                  </button>
                </li>
              ))}
              {integrations?.length === 0 && <p className="text-xs text-gray-400">Zatím žádná integrace.</p>}
            </ul>
          </div>

          <div className="rounded-xl border border-gray-200 bg-white p-4">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Nová integrace</h2>
            <div className="space-y-2">
              <input
                value={newName}
                onChange={(e) => setNewName(e.target.value)}
                className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
                placeholder="Název"
              />
              <select
                value={newType}
                onChange={(e) => setNewType(e.target.value as "MOCK" | "CSV" | "REST")}
                className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
              >
                <option value="MOCK">MOCK (demo data)</option>
                <option value="CSV">CSV (import souboru)</option>
                <option value="REST">REST (API zákazníka)</option>
              </select>

              {newType === "CSV" && (
                <input
                  value={csvPath}
                  onChange={(e) => setCsvPath(e.target.value)}
                  placeholder="Název souboru v importním adresáři (např. products.csv)"
                  className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
                />
              )}
              {newType === "REST" && (
                <>
                  <input
                    value={restUrl}
                    onChange={(e) => setRestUrl(e.target.value)}
                    placeholder="Base URL API"
                    className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
                  />
                  <input
                    value={restApiKey}
                    onChange={(e) => setRestApiKey(e.target.value)}
                    placeholder="API klíč"
                    type="password"
                    className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
                  />
                </>
              )}

              <div>
                <label className="mb-1 block text-xs text-gray-500">
                  Práh pro podezřelou cenovou změnu (%): {newThreshold}
                </label>
                <input
                  type="range"
                  min={5}
                  max={95}
                  value={newThreshold}
                  onChange={(e) => setNewThreshold(Number(e.target.value))}
                  className="w-full"
                />
                <p className="mt-1 text-xs text-gray-400">
                  Změny nad tento práh (např. 39.90 → 0.39) se nikdy neaplikují automaticky.
                </p>
              </div>

              <button
                onClick={createIntegration}
                className="w-full rounded-lg bg-brand-500 px-3 py-2 text-sm font-medium text-white hover:bg-brand-600"
              >
                Vytvořit integraci
              </button>
            </div>
          </div>
        </div>

        <div className="col-span-2 space-y-4">
          {activeIntegration && (
            <div className="rounded-xl border border-gray-200 bg-white p-4">
              <div className="mb-3 flex items-center justify-between">
                <h2 className="text-sm font-semibold text-gray-700">{activeIntegration.name}</h2>
                <button
                  onClick={() => triggerSync(activeIntegration.id)}
                  disabled={syncing}
                  className="rounded-lg bg-brand-500 px-3 py-1.5 text-xs font-medium text-white hover:bg-brand-600 disabled:opacity-40"
                >
                  {syncing ? "Synchronizuji…" : "Spustit synchronizaci"}
                </button>
              </div>
              <p className="text-xs text-gray-400">
                Typ: {activeIntegration.type} · Práh podezřelé změny: {activeIntegration.max_auto_price_change_percent}%
              </p>
            </div>
          )}

          {activeId && (
            <div className="overflow-hidden rounded-xl border border-gray-200 bg-white">
              <table className="w-full text-sm">
                <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
                  <tr>
                    <th className="px-4 py-3">Spuštěno</th>
                    <th className="px-4 py-3">Status</th>
                    <th className="px-4 py-3">Načteno</th>
                    <th className="px-4 py-3">Změny cen</th>
                    <th className="px-4 py-3">Chyby</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100">
                  {syncs?.map((s) => (
                    <tr key={s.id} onClick={() => setSelectedSync(s)} className="cursor-pointer hover:bg-gray-50">
                      <td className="px-4 py-3 text-xs text-gray-500">{new Date(s.started_at).toLocaleString("cs-CZ")}</td>
                      <td className="px-4 py-3"><StatusBadge status={s.status} /></td>
                      <td className="px-4 py-3">{s.imported_products} ({s.created_products} nové / {s.updated_products} aktualiz.)</td>
                      <td className="px-4 py-3">{s.price_changes}</td>
                      <td className="px-4 py-3">
                        <span className={s.errors > 0 ? "text-red-600" : "text-gray-400"}>{s.errors}</span>
                      </td>
                    </tr>
                  ))}
                  {syncs?.length === 0 && (
                    <tr>
                      <td className="px-4 py-4 text-xs text-gray-400" colSpan={5}>Zatím žádná synchronizace.</td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          )}

          {selectedSync && (
            <div className="rounded-xl border border-gray-200 bg-white p-4">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">
                Detail synchronizace — {new Date(selectedSync.started_at).toLocaleString("cs-CZ")}
              </h2>

              {selectedSync.flagged_price_changes?.length > 0 && (
                <div className="mb-4">
                  <p className="mb-2 text-xs font-medium text-red-600">
                    Podezřelé cenové změny (nebyly aplikovány automaticky):
                  </p>
                  <table className="w-full text-xs">
                    <thead className="text-gray-400">
                      <tr>
                        <th className="pb-1 text-left">Produkt</th>
                        <th className="pb-1 text-left">Původní</th>
                        <th className="pb-1 text-left">Nová</th>
                        <th className="pb-1 text-left">Změna</th>
                      </tr>
                    </thead>
                    <tbody>
                      {selectedSync.flagged_price_changes.map((f, idx) => (
                        <tr key={idx} className="border-t border-gray-100">
                          <td className="py-1">{f.product_name}</td>
                          <td className="py-1">{f.old_price.toFixed(2)}</td>
                          <td className="py-1 text-red-600">{f.new_price.toFixed(2)}</td>
                          <td className="py-1">{f.change_percent}%</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              {selectedSync.error_details && selectedSync.error_details.length > 0 && (
                <div>
                  <p className="mb-2 text-xs font-medium text-red-600">Chyby:</p>
                  <ul className="space-y-1 text-xs text-gray-600">
                    {selectedSync.error_details.map((e, idx) => (
                      <li key={idx}>{e.error}</li>
                    ))}
                  </ul>
                </div>
              )}

              {(!selectedSync.flagged_price_changes || selectedSync.flagged_price_changes.length === 0) &&
                (!selectedSync.error_details || selectedSync.error_details.length === 0) && (
                  <p className="text-xs text-gray-400">Žádné chyby ani podezřelé změny.</p>
                )}
            </div>
          )}
        </div>
      </div>
    </AppShell>
  );
}
