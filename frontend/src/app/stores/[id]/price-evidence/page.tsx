"use client";

import Link from "next/link";
import { useParams } from "next/navigation";
import { useState } from "react";
import AppShell from "@/components/AppShell";
import { apiDownload, apiFetch } from "@/lib/api";
import { describeApiError } from "@/lib/storeHelpers";
import { useCurrentUser } from "@/lib/useCurrentUser";

interface EvidenceRow {
  id: string;
  device_id: string;
  hardware_id: string | null;
  ean: string | null;
  product_name: string | null;
  displayed_price: number | null;
  currency: string | null;
  confirmed_at: string;
  shown_until: string | null;
  last_readback_at: string | null;
  confirmation_level: string;
  content_hash: string | null;
  price_source: string;
}

interface EvidencePage {
  store_name: string;
  items: EvidenceRow[];
  truncated: boolean;
  retention_days: number;
}

const LEVEL_LABELS: Record<string, string> = {
  DISPLAY_CONFIRMED: "potvrzeno čtením displeje", DEVICE_ACKNOWLEDGED: "potvrzeno zařízením",
  GATEWAY_ACCEPTED: "přijato gateway", PROVIDER_ACCEPTED: "přijato providerem", NONE: "bez důkazu",
};

/** Hodnota <input type="datetime-local"> v místním čase prohlížeče -> ISO 8601 s časovou zónou (UTC). */
function toIso(local: string): string | null {
  const parsed = new Date(local);
  return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString();
}

function localInput(date: Date): string {
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

const stamp = (iso: string | null) => (iso ? new Date(iso).toLocaleString("cs-CZ") : "—");

/**
 * 8A-2B-11: cenová evidence prodejny — důkaz „kdy cenovka ukazovala jakou cenu“ (jen správce; backend vrací 403
 * ostatním). Období je povinné; náhled ukáže prvních 500 záznamů, plný rozsah dává export CSV. Každý export se
 * zapisuje do auditu.
 */
export default function PriceEvidencePage() {
  const params = useParams<{ id: string }>();
  const storeId = params.id;
  const { isAdmin, isLoading: meLoading } = useCurrentUser();
  const [since, setSince] = useState(() => localInput(new Date(Date.now() - 7 * 86400000)));
  const [until, setUntil] = useState(() => localInput(new Date()));
  const [productId, setProductId] = useState("");
  const [data, setData] = useState<EvidencePage | null>(null);
  const [busy, setBusy] = useState<"load" | "export" | null>(null);
  const [error, setError] = useState<string | null>(null);

  function query(): string | null {
    const from = toIso(since);
    const to = toIso(until);
    if (!from || !to) {
      setError("Zadejte platné období.");
      return null;
    }
    const search = new URLSearchParams({ from, to });
    if (productId.trim()) search.set("product_id", productId.trim());
    return search.toString();
  }

  async function load() {
    const search = query();
    if (!search) return;
    setBusy("load");
    setError(null);
    try {
      setData(await apiFetch<EvidencePage>(`/api/stores/${storeId}/price-evidence?${search}`));
    } catch (e) {
      setData(null);
      setError(describeApiError(e, "Evidenci se nepodařilo načíst"));
    } finally {
      setBusy(null);
    }
  }

  async function exportCsv() {
    const search = query();
    if (!search) return;
    setBusy("export");
    setError(null);
    try {
      await apiDownload(`/api/stores/${storeId}/price-evidence/export?${search}`, "cenova-evidence.csv");
    } catch (e) {
      setError(describeApiError(e, "Export se nepodařil"));
    } finally {
      setBusy(null);
    }
  }

  return (
    <AppShell>
      <Link href={`/stores/${storeId}`} className="text-sm text-brand-600 hover:underline">← Zpět na prodejnu</Link>
      <h1 className="mb-1 mt-3 text-lg font-semibold">Cenová evidence{data ? ` — ${data.store_name}` : ""}</h1>
      <p className="mb-4 text-sm text-gray-500">
        Kdy která cenovka prokazatelně ukazovala jakou cenu. Záznam vzniká při každém potvrzení nového obsahu cenovky
        a nelze ho změnit.
      </p>

      {!meLoading && !isAdmin ? (
        <p role="alert" className="rounded-md bg-amber-50 px-3 py-2 text-sm text-amber-700" data-testid="evidence-forbidden">
          Cenovou evidenci smí zobrazit a exportovat jen správce.
        </p>
      ) : (
        <>
          <form
            className="mb-4 flex flex-wrap items-end gap-3 rounded-xl border border-gray-200 bg-white p-4"
            onSubmit={(e) => {
              e.preventDefault();
              load();
            }}
          >
            <label className="block text-xs font-medium text-gray-500">
              Od
              <input type="datetime-local" value={since} onChange={(e) => setSince(e.target.value)} required
                     className="mt-1 block rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-800" />
            </label>
            <label className="block text-xs font-medium text-gray-500">
              Do
              <input type="datetime-local" value={until} onChange={(e) => setUntil(e.target.value)} required
                     className="mt-1 block rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-800" />
            </label>
            <label className="block text-xs font-medium text-gray-500">
              ID produktu (volitelné)
              <input value={productId} onChange={(e) => setProductId(e.target.value)} placeholder="UUID produktu"
                     className="mt-1 block w-72 rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-800" />
            </label>
            <button type="submit" disabled={busy !== null} data-testid="evidence-load"
                    className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-700 hover:bg-gray-50 disabled:opacity-40">
              {busy === "load" ? "Načítám…" : "Zobrazit"}
            </button>
            <button type="button" onClick={exportCsv} disabled={busy !== null} data-testid="evidence-export"
                    className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40">
              {busy === "export" ? "Exportuji…" : "Export CSV"}
            </button>
          </form>

          {error && <p role="alert" className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{error}</p>}

          {data && (
            <>
              <p className="mb-2 text-xs text-gray-500">
                Zobrazeno {data.items.length} záznamů{data.truncated ? " (náhled je zkrácený — celý rozsah je v exportu)" : ""}.
                Evidence se uchovává {Math.round(data.retention_days / 365)} roky.
              </p>
              <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
                <table className="w-full text-sm" data-testid="evidence-table">
                  <thead className="bg-gray-50 text-left text-xs uppercase text-gray-500">
                    <tr>
                      <th className="px-4 py-3">Cenovka</th>
                      <th className="px-4 py-3">Produkt</th>
                      <th className="px-4 py-3 text-right">Zobrazená cena</th>
                      <th className="px-4 py-3">Zobrazeno od</th>
                      <th className="px-4 py-3">Zobrazeno do</th>
                      <th className="px-4 py-3">Důkaz</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100">
                    {data.items.length === 0 && (
                      <tr>
                        <td colSpan={6} className="px-4 py-6 text-center text-gray-400">V tomto období není žádný záznam.</td>
                      </tr>
                    )}
                    {data.items.map((row) => (
                      <tr key={row.id}>
                        <td className="px-4 py-2">
                          <Link href={`/esl/${row.device_id}`} className="font-medium text-brand-700 hover:underline">
                            {row.hardware_id ?? row.device_id}
                          </Link>
                        </td>
                        <td className="px-4 py-2 text-gray-700">
                          {row.product_name ?? "—"}
                          {row.ean && <span className="ml-2 text-xs text-gray-400">EAN {row.ean}</span>}
                        </td>
                        <td className="px-4 py-2 text-right font-medium text-gray-900">
                          {row.displayed_price === null
                            ? <span className="font-normal text-gray-400" title="Obsah na displeji neodpovídá žádnému známému renderu">neznámý obsah</span>
                            : `${row.displayed_price.toFixed(2).replace(".", ",")} ${row.currency ?? ""}`}
                        </td>
                        <td className="px-4 py-2 text-gray-600">{stamp(row.confirmed_at)}</td>
                        <td className="px-4 py-2 text-gray-600">
                          {row.shown_until ? stamp(row.shown_until) : `dosud (naposledy ověřeno ${stamp(row.last_readback_at)})`}
                        </td>
                        <td className="px-4 py-2 text-xs text-gray-500" title={row.content_hash ?? undefined}>
                          {LEVEL_LABELS[row.confirmation_level] ?? row.confirmation_level}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </>
      )}
    </AppShell>
  );
}
