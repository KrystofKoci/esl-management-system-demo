"use client";

import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { Product } from "@/types";

const fetcher = (path: string) => apiFetch<Product[]>(path);

export default function ProductsPage() {
  const [q, setQ] = useState("");
  const { data, isLoading, mutate } = useSWR(`/api/products?q=${encodeURIComponent(q)}`, fetcher);
  const [priceEdits, setPriceEdits] = useState<Record<string, string>>({});
  const [savingId, setSavingId] = useState<string | null>(null);
  // E2E-2: změna ceny jen s PRICE_WRITE (READ_ONLY ani STORE_OPERATOR ho nemají — backend
  // by request stejně zamítl 403); UI jen skrývá akci, kterou by uživatel nemohl dokončit.
  const { can } = useCurrentUser();
  const canChangePrice = can("price:write");

  async function handlePriceChange(productId: string) {
    const newPrice = priceEdits[productId];
    if (!newPrice) return;
    setSavingId(productId);
    try {
      await apiFetch(`/api/products/${productId}/price`, {
        method: "POST",
        body: JSON.stringify({ new_price: parseFloat(newPrice), currency: "CZK", source: "MANUAL" }),
      });
      setPriceEdits((prev) => ({ ...prev, [productId]: "" }));
      mutate();
    } catch (err) {
      alert(err instanceof Error ? err.message : "Změna ceny selhala");
    } finally {
      setSavingId(null);
    }
  }

  return (
    <AppShell>
      <div className="mb-6 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Produkty</h1>
        <input
          aria-label="Hledat produkty"
          placeholder="Hledat podle EAN / názvu / ESL ID…"
          value={q}
          onChange={(e) => setQ(e.target.value)}
          className="w-72 rounded-lg border border-gray-300 px-3 py-2 text-sm focus:border-brand-500 focus:outline-none"
        />
      </div>

      <div className="max-h-[70vh] overflow-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm">
          <thead className="sticky top-0 z-10 bg-gray-50 text-left text-xs uppercase text-gray-500 shadow-sm">
            <tr>
              <th className="px-4 py-3">Název</th>
              <th className="px-4 py-3">EAN</th>
              <th className="px-4 py-3">Cena</th>
              <th className="px-4 py-3">Jednotková cena</th>
              {canChangePrice && <th className="px-4 py-3">Nová cena</th>}
              {canChangePrice && <th className="px-4 py-3" />}
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {isLoading && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={canChangePrice ? 6 : 4}>Načítám…</td>
              </tr>
            )}
            {data?.map((p) => (
              <tr key={p.id}>
                <td className="px-4 py-3 font-medium">{p.name}</td>
                <td className="px-4 py-3 text-gray-500">{p.ean || "—"}</td>
                <td className="px-4 py-3">{p.base_price.toFixed(2)} {p.currency}</td>
                <td className="px-4 py-3 text-gray-500">
                  {p.unit_price ? `${p.unit_price.toFixed(2)} ${p.currency}/${p.unit_price_unit}` : "—"}
                </td>
                {canChangePrice && (
                  <td className="px-4 py-3">
                    <input
                      type="number"
                      step="0.01"
                      placeholder="Kč"
                      aria-label={`Nová cena pro ${p.name}`}
                      value={priceEdits[p.id] || ""}
                      onChange={(e) => setPriceEdits((prev) => ({ ...prev, [p.id]: e.target.value }))}
                      className="w-24 rounded-md border border-gray-300 px-2 py-1 text-sm"
                    />
                  </td>
                )}
                {canChangePrice && (
                  <td className="px-4 py-3">
                    <button
                      aria-label={`Změnit cenu produktu ${p.name}`}
                      onClick={() => handlePriceChange(p.id)}
                      disabled={savingId === p.id || !priceEdits[p.id]}
                      className="rounded-md bg-brand-500 px-3 py-1 text-xs font-medium text-white hover:bg-brand-600 disabled:opacity-40"
                    >
                      {savingId === p.id ? "Ukládám…" : "Změnit cenu"}
                    </button>
                  </td>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </AppShell>
  );
}
