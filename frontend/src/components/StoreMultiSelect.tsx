"use client";

import { useState } from "react";
import { Store } from "@/types";

/**
 * Vyhledávatelný multi-select prodejen. Extrahováno z admin/users/page.tsx
 * (PROMO-3A6B) do sdílené komponenty, protože Campaign store editace
 * potřebuje přesně stejné UI — žádná druhá implementace stejného patternu
 * (viz PROMO-3A6A zadání bod 11: "shared multi-select budeme řešit až ve
 * fázi, kde je skutečně potřeba" — Campaign editace je přesně tahle fáze).
 *
 * Selection state (`selectedIds`) žije u volajícího a je nezávislý na
 * lokálním vyhledávacím textu (`query`) — filtrování mění jen to, co se
 * VYPISUJE, nikdy ne to, co je VYBRANÉ, takže odškrtnutí/scroll/hledání
 * nikdy nemůže tiše ztratit už vybranou prodejnu.
 *
 * `stores` musí pocházet z existující RBAC-scoped `GET /api/stores` — tahle
 * komponenta sama žádná data nenačítá a nijak store scope neřeší.
 */
export default function StoreMultiSelect({
  stores,
  selectedIds,
  onChange,
}: {
  stores: Store[];
  selectedIds: string[];
  onChange: (ids: string[]) => void;
}) {
  const [query, setQuery] = useState("");

  if (stores.length === 0) {
    return <p className="text-xs text-gray-400">Žádné prodejny nejsou k dispozici.</p>;
  }

  const q = query.trim().toLowerCase();
  const filtered = !q
    ? stores
    : stores.filter(
        (s) =>
          s.name.toLowerCase().includes(q) ||
          s.city.toLowerCase().includes(q) ||
          s.address.toLowerCase().includes(q) ||
          s.postal_code.toLowerCase().includes(q)
      );

  function toggle(storeId: string) {
    onChange(selectedIds.includes(storeId) ? selectedIds.filter((id) => id !== storeId) : [...selectedIds, storeId]);
  }

  return (
    <div className="space-y-2">
      <input
        type="text"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
        aria-label="Hledat prodejnu"
        placeholder="Hledat podle názvu, města nebo adresy…"
        className="w-full rounded-md border border-gray-300 px-2 py-1.5 text-sm"
      />
      <div className="max-h-56 space-y-1 overflow-y-auto rounded-md border border-gray-100 p-2">
        {filtered.length === 0 && (
          <p className="px-1 py-1 text-xs text-gray-400">Žádný výsledek pro toto hledání.</p>
        )}
        {filtered.map((s) => (
          <label key={s.id} className="flex items-start gap-2 rounded-md px-1 py-1 text-sm hover:bg-gray-50">
            <input
              type="checkbox"
              checked={selectedIds.includes(s.id)}
              onChange={() => toggle(s.id)}
              className="mt-0.5"
            />
            <span>
              <span className="block text-gray-800">{s.name}</span>
              <span className="block text-xs text-gray-400">
                {s.city}
                {s.address ? ` · ${s.address}` : ""}
                {s.postal_code ? `, ${s.postal_code}` : ""}
              </span>
            </span>
          </label>
        ))}
      </div>
      <p className="text-xs text-gray-500">Vybráno: {selectedIds.length}</p>
    </div>
  );
}
