"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import StoreForm from "@/components/StoreForm";
import { apiFetch } from "@/lib/api";
import {
  describeApiError, EMPTY_STORE_FORM, formToPayload, invalidateStoreCaches, StoreFormValues,
} from "@/lib/storeHelpers";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { Store } from "@/types";

const storesFetcher = (path: string) => apiFetch<Store[]>(path);

/**
 * STORE-UI-2: přehled a zakládání prodejen. Stránka i navigace jsou jen pro
 * SUPER_ADMIN/TENANT_ADMIN (`isAdmin`, stejně jako /integrations a
 * /admin/users) — čistě UX vrstva; backend (require_permission(STORE_WRITE)
 * + store scope) zůstává jedinou autoritou.
 */
export default function StoresPage() {
  const router = useRouter();
  // E2E-2: seznam čte každý (backend GET /api/stores vrací store-scoped rolím jen jejich
  // prodejny); vytvoření/úprava jen se STORE_WRITE.
  const { can, isLoading: meLoading } = useCurrentUser();
  const canWrite = can("store:write");
  const { data: stores, error, isLoading } = useSWR(!meLoading ? "/api/stores" : null, storesFetcher, {
    shouldRetryOnError: false,
  });
  const [showForm, setShowForm] = useState(false);
  const [form, setForm] = useState<StoreFormValues>(EMPTY_STORE_FORM);
  const [formError, setFormError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  async function handleCreate() {
    const { payload, errors } = formToPayload(form);
    if (!payload) {
      setFormError(errors.join("\n"));
      return;
    }
    setSubmitting(true);
    setFormError(null);
    try {
      // StoreCreate nepřijímá is_active (nová prodejna je vždy aktivní).
      const { is_active: _ignored, ...createPayload } = payload;
      const created = await apiFetch<Store>("/api/stores", { method: "POST", body: JSON.stringify(createPayload) });
      invalidateStoreCaches();
      router.push(`/stores/${created.id}`);
    } catch (e) {
      setFormError(describeApiError(e, "Vytvoření prodejny selhalo"));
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

  return (
    <AppShell>
      <div className="mb-6 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Prodejny</h1>
        {canWrite && !showForm && (
          <button
            onClick={() => {
              setForm(EMPTY_STORE_FORM);
              setFormError(null);
              setShowForm(true);
            }}
            className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600"
          >
            Nová prodejna
          </button>
        )}
      </div>

      {showForm && (
        <div className="mb-6">
          <h2 className="mb-2 text-sm font-semibold text-gray-700">Nová prodejna</h2>
          <StoreForm
            values={form}
            onChange={setForm}
            showIsActive={false}
            submitting={submitting}
            submitLabel="Vytvořit prodejnu"
            error={formError}
            onSubmit={handleCreate}
            onCancel={() => setShowForm(false)}
          />
        </div>
      )}

      {error && (
        <p className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">
          {describeApiError(error, "Načtení prodejen selhalo")}
        </p>
      )}

      <div className="overflow-x-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm">
          <thead className="border-b border-gray-100 text-left text-xs uppercase text-gray-400">
            <tr>
              <th className="px-4 py-3">Název</th>
              <th className="px-4 py-3">Externí ID</th>
              <th className="px-4 py-3">Adresa</th>
              <th className="px-4 py-3">Město</th>
              <th className="px-4 py-3">PSČ</th>
              <th className="px-4 py-3">Stav</th>
              <th className="px-4 py-3 text-right">Akce</th>
            </tr>
          </thead>
          <tbody>
            {isLoading && (
              <tr>
                <td colSpan={7} className="px-4 py-6 text-center text-gray-400">
                  Načítám…
                </td>
              </tr>
            )}
            {stores && stores.length === 0 && (
              <tr>
                <td colSpan={7} className="px-4 py-6 text-center text-gray-400">
                  Zatím žádné prodejny.
                </td>
              </tr>
            )}
            {stores?.map((s) => (
              <tr key={s.id} className="border-b border-gray-50 last:border-0">
                <td className="px-4 py-3 font-medium text-gray-800">
                  <Link href={`/stores/${s.id}`} className="hover:text-brand-600 hover:underline">
                    {s.name}
                  </Link>
                </td>
                <td className="px-4 py-3 text-gray-600">{s.external_id || "—"}</td>
                <td className="px-4 py-3 text-gray-600">{s.address || "—"}</td>
                <td className="px-4 py-3 text-gray-600">{s.city || "—"}</td>
                <td className="px-4 py-3 text-gray-600">{s.postal_code || "—"}</td>
                <td className="px-4 py-3">
                  <StatusBadge status={s.is_active ? "ACTIVE" : "INACTIVE"} />
                </td>
                <td className="space-x-3 whitespace-nowrap px-4 py-3 text-right">
                  <Link href={`/stores/${s.id}`} aria-label={`Detail prodejny ${s.name}`} className="text-xs font-medium text-brand-600 hover:underline">
                    Detail
                  </Link>
                  {canWrite && (
                    <Link href={`/stores/${s.id}?edit=1`} aria-label={`Upravit prodejnu ${s.name}`} className="text-xs font-medium text-gray-600 hover:underline">
                      Upravit
                    </Link>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </AppShell>
  );
}
