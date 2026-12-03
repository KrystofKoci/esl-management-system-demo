"use client";

import Link from "next/link";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { Store } from "@/types";

const storesFetcher = (path: string) => apiFetch<Store[]>(path);

// Jediný aktuálně zaregistrovaný ESL adaptér (backend/app/adapters/esl/registry.py)
// — Hanshow/BluetoothSIG adaptéry se registrují jen volitelně a zatím nejsou
// nakonfigurované; POST /api/esl s jiným adapter_type by backend odmítl
// (ValueError "Neznámý nebo nenakonfigurovaný ESL adapter_type").
const ADAPTER_TYPES = ["simulator"];

interface RegisterForm {
  hardware_id: string;
  manufacturer: string;
  model: string;
  adapter_type: string;
  store_id: string;
}

// Hodnoty odpovídají backendovým defaultům (app/schemas/esl.py::ESLDeviceCreate) —
// pre-vyplněné, aby uživatel nemusel nic vymýšlet, ale šlo je přepsat.
const EMPTY_FORM: RegisterForm = {
  hardware_id: "",
  manufacturer: "simulator",
  model: "SIM-1",
  adapter_type: "simulator",
  store_id: "",
};

interface CreatedDevice {
  id: string;
  hardware_id: string;
}

/**
 * Registrace NOVÉHO ESL zařízení (POST /api/esl) — chybějící frontend
 * funkcionalita zjištěná READ-ONLY auditem workflow "/esl/assign" (ten
 * pouze VYHLEDÁVÁ a PŘIŘAZUJE existující zařízení, nikdy je nevytváří).
 * Backend (require_permission(ESL_UPDATE) + require_store_access, viz
 * app/api/routes/esl.py::create_device) je jediná skutečná autorita —
 * frontendový guard níže je čistě UX vrstva, stejně jako zbytek RBAC v appce.
 *
 * display_width/display_height/display_colors/capabilities se z formuláře
 * záměrně neposílají — ESLDeviceCreate pro ně má bezpečné Pydantic defaulty
 * a základní registrace je nepotřebuje.
 */
export default function RegisterESLPage() {
  const { isReadOnly, isLoading: meLoading } = useCurrentUser();
  const {
    data: stores,
    error: storesError,
    isLoading: storesLoading,
  } = useSWR("/api/stores", storesFetcher, { shouldRetryOnError: false });

  const [form, setForm] = useState<RegisterForm>(EMPTY_FORM);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [created, setCreated] = useState<CreatedDevice | null>(null);

  async function handleSubmit() {
    if (submitting) return;
    setError(null);
    setCreated(null);
    if (!form.hardware_id.trim()) {
      setError("Vyplňte hardware ID zařízení.");
      return;
    }
    if (!form.store_id) {
      setError("Vyberte prodejnu.");
      return;
    }
    setSubmitting(true);
    try {
      const device = await apiFetch<CreatedDevice>("/api/esl", {
        method: "POST",
        body: JSON.stringify({
          hardware_id: form.hardware_id.trim(),
          manufacturer: form.manufacturer.trim() || undefined,
          model: form.model.trim() || undefined,
          adapter_type: form.adapter_type,
          store_id: form.store_id,
        }),
      });
      setCreated(device);
      setForm((f) => ({ ...f, hardware_id: "" }));
    } catch (err) {
      // Backend vrací srozumitelné české detail hlášky pro všechny relevantní
      // chyby (409 duplicitní hardware_id, 403 chybějící ESL_UPDATE / cizí
      // prodejna, viz app/api/routes/esl.py a app/core/deps.py) — apiFetch
      // je propaguje beze změny, žádné speciální ošetření podle status kódu
      // není potřeba ani žádoucí (neskrývat jiné chyby).
      setError(err instanceof Error ? err.message : "Registrace zařízení selhala");
    } finally {
      setSubmitting(false);
    }
  }

  if (meLoading) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  if (isReadOnly) {
    // Backend by request stejně zamítl 403 (chybí ESL_UPDATE) — tohle je jen
    // srozumitelná zpráva místo prázdné/rozbité stránky, kdyby sem READ_ONLY
    // dorazil přímým odkazem (stejný vzor jako admin/users/page.tsx).
    return (
      <AppShell>
        <p className="text-sm text-gray-500">
          Tato stránka je dostupná pouze rolím, které smí spravovat ESL zařízení.
        </p>
      </AppShell>
    );
  }

  return (
    <AppShell>
      <h1 className="mb-1 text-lg font-semibold">Registrovat nové ESL</h1>
      <p className="mb-6 text-sm text-gray-500">
        Založí nový záznam zařízení. Přiřazení k produktu proveďte následně na stránce „Přiřadit ESL".
      </p>

      <div className="max-w-md space-y-4 rounded-xl border border-gray-200 bg-white p-5">
        <div>
          <label htmlFor="reg-hardware-id" className="mb-1 block text-xs font-medium text-gray-500">Hardware ID</label>
          <input id="reg-hardware-id"
            value={form.hardware_id}
            onChange={(e) => setForm((f) => ({ ...f, hardware_id: e.target.value }))}
            placeholder="např. ACCEPT-BRNO-001"
            className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm font-mono focus:border-brand-500 focus:outline-none"
          />
        </div>

        <div>
          <label htmlFor="reg-store" className="mb-1 block text-xs font-medium text-gray-500">Prodejna</label>
          {storesLoading && <p className="text-xs text-gray-400">Načítám prodejny…</p>}
          {storesError && <p className="text-xs text-red-600">Nepodařilo se načíst seznam prodejen.</p>}
          {stores && stores.length === 0 && (
            <p className="text-xs text-gray-400">Žádné prodejny nejsou k dispozici.</p>
          )}
          {stores && stores.length > 0 && (
            <select id="reg-store"
              value={form.store_id}
              onChange={(e) => setForm((f) => ({ ...f, store_id: e.target.value }))}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            >
              <option value="">Vyberte prodejnu…</option>
              {stores.map((s) => (
                <option key={s.id} value={s.id}>{s.name}</option>
              ))}
            </select>
          )}
        </div>

        <div>
          <label htmlFor="reg-adapter" className="mb-1 block text-xs font-medium text-gray-500">Adapter</label>
          <select id="reg-adapter"
            value={form.adapter_type}
            onChange={(e) => setForm((f) => ({ ...f, adapter_type: e.target.value }))}
            className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
          >
            {ADAPTER_TYPES.map((a) => (
              <option key={a} value={a}>{a}</option>
            ))}
          </select>
        </div>

        <div className="grid grid-cols-2 gap-3">
          <div>
            <label htmlFor="reg-manufacturer" className="mb-1 block text-xs font-medium text-gray-500">Výrobce</label>
            <input id="reg-manufacturer"
              value={form.manufacturer}
              onChange={(e) => setForm((f) => ({ ...f, manufacturer: e.target.value }))}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <div>
            <label htmlFor="reg-model" className="mb-1 block text-xs font-medium text-gray-500">Model</label>
            <input id="reg-model"
              value={form.model}
              onChange={(e) => setForm((f) => ({ ...f, model: e.target.value }))}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
        </div>

        {error && <p className="text-sm text-red-600">{error}</p>}

        {created && (
          <p className="rounded-md bg-green-50 px-3 py-2 text-sm text-green-700">
            ESL <span className="font-mono">{created.hardware_id}</span> bylo úspěšně zaregistrováno.{" "}
            <Link href={`/esl/${created.id}`} className="font-medium underline">
              Zobrazit detail
            </Link>{" "}
            ·{" "}
            <Link href="/esl" className="font-medium underline">
              Zpět na seznam ESL
            </Link>
          </p>
        )}

        <button
          onClick={handleSubmit}
          disabled={submitting}
          className="w-full rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
        >
          {submitting ? "Registruji…" : "Registrovat ESL"}
        </button>
      </div>
    </AppShell>
  );
}
