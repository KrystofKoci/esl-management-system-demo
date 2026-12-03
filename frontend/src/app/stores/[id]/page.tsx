"use client";

import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import ConfirmDialog from "@/components/ConfirmDialog";
import LocationTree from "@/components/LocationTree";
import StatusBadge from "@/components/StatusBadge";
import StoreForm from "@/components/StoreForm";
import StoreModeControl from "@/components/StoreModeControl";
import StoreSummaryPanel from "@/components/StoreSummaryPanel";
import { apiFetch, ApiError } from "@/lib/api";
import {
  describeApiError, diffStorePayload, formToPayload, invalidateStoreCaches, storeToForm, StoreFormValues,
} from "@/lib/storeHelpers";
import { ModeBadge } from "@/lib/storeSummary";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { Store } from "@/types";

const storeFetcher = (path: string) => apiFetch<Store>(path);

function formatGps(s: Store): string {
  if (s.gps_lat === null && s.gps_lng === null) return "—";
  return `${s.gps_lat ?? "—"}, ${s.gps_lng ?? "—"}`;
}

/**
 * STORE-UI-2: detail prodejny — metadata (GET/PATCH /api/stores/{id}),
 * bezpečné DELETE s potvrzením a location hierarchie (LocationTree).
 * Žádný optimistic update: po každé mutation se revalidují SWR klíče
 * a zobrazuje se výhradně backend truth.
 */
export default function StoreDetailPage() {
  const params = useParams<{ id: string }>();
  const storeId = params.id;
  const router = useRouter();
  // E2E-2: detail/hierarchii smí ČÍST každý, komu to backend dovolí (require_store_access —
  // tenant-wide role + uživatelé přiřazení k prodejně); mutace jen se STORE_WRITE.
  const { can, isAdmin, isLoading: meLoading } = useCurrentUser();
  const canWrite = can("store:write");
  const detailKey = !meLoading && storeId ? `/api/stores/${storeId}` : null;
  const { data: store, error, isLoading } = useSWR(detailKey, storeFetcher, { shouldRetryOnError: false });

  const [editing, setEditing] = useState(false);
  const [form, setForm] = useState<StoreFormValues | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);

  const [deleteOpen, setDeleteOpen] = useState(false);
  const [deleteBusy, setDeleteBusy] = useState(false);
  const [deleteError, setDeleteError] = useState<string | null>(null);
  const [deleteConflict, setDeleteConflict] = useState(false);
  const [deactivating, setDeactivating] = useState(false);

  // "Upravit" z přehledu (/stores/{id}?edit=1) otevře rovnou editaci —
  // čte se z window.location, aby stránka nepotřebovala Suspense boundary
  // kvůli useSearchParams.
  const [wantsEdit, setWantsEdit] = useState(false);
  useEffect(() => {
    setWantsEdit(new URLSearchParams(window.location.search).get("edit") === "1");
  }, []);
  useEffect(() => {
    if (wantsEdit && store && !editing) {
      setForm(storeToForm(store));
      setEditing(true);
      setWantsEdit(false);
    }
  }, [wantsEdit, store, editing]);

  function startEdit() {
    if (!store) return;
    setForm(storeToForm(store));
    setFormError(null);
    setNotice(null);
    setEditing(true);
  }

  async function handleSave() {
    if (!store || !form) return;
    const { payload, errors } = formToPayload(form);
    if (!payload) {
      setFormError(errors.join("\n"));
      return;
    }
    // Posílají se jen změněná pole; vymazaný nullable údaj (external_id/GPS)
    // jde jako explicitní null, viz formToPayload.
    const diff = diffStorePayload(store, payload);
    if (Object.keys(diff).length === 0) {
      setEditing(false);
      setNotice("Žádné změny k uložení.");
      return;
    }
    setSaving(true);
    setFormError(null);
    try {
      await apiFetch<Store>(`/api/stores/${store.id}`, { method: "PATCH", body: JSON.stringify(diff) });
      invalidateStoreCaches(store.id);
      setEditing(false);
      setNotice("Změny byly uloženy.");
    } catch (e) {
      setFormError(describeApiError(e, "Uložení prodejny selhalo"));
      if (e instanceof ApiError && e.status === 404) invalidateStoreCaches(store.id);
    } finally {
      setSaving(false);
    }
  }

  function openDelete() {
    setDeleteError(null);
    setDeleteConflict(false);
    setDeleteOpen(true);
  }

  async function handleDelete() {
    if (!store) return;
    setDeleteBusy(true);
    setDeleteError(null);
    try {
      await apiFetch(`/api/stores/${store.id}`, { method: "DELETE" });
      // Detail klíč se úmyslně nerevaliduje (skončil by 404) — jen seznam.
      invalidateStoreCaches();
      router.push("/stores");
    } catch (e) {
      setDeleteError(describeApiError(e, "Smazání prodejny selhalo"));
      setDeleteConflict(e instanceof ApiError && e.status === 409);
      setDeleteBusy(false);
    }
  }

  // Bezpečná alternativa k DELETE při 409 — spustí se VÝHRADNĚ explicitním
  // kliknutím uživatele, nikdy automaticky.
  async function handleDeactivate() {
    if (!store) return;
    setDeactivating(true);
    try {
      await apiFetch<Store>(`/api/stores/${store.id}`, { method: "PATCH", body: JSON.stringify({ is_active: false }) });
      invalidateStoreCaches(store.id);
      setDeleteOpen(false);
      setNotice("Prodejna byla deaktivována (is_active = false). Data a vazby zůstala zachována.");
    } catch (e) {
      setDeleteError(describeApiError(e, "Deaktivace prodejny selhala"));
    } finally {
      setDeactivating(false);
    }
  }

  if (meLoading) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  if (error) {
    return (
      <AppShell>
        <Link href="/stores" className="text-sm text-brand-600 hover:underline">
          ← Zpět na prodejny
        </Link>
        <p className="mt-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">
          {describeApiError(error, "Načtení prodejny selhalo")}
        </p>
      </AppShell>
    );
  }

  if (isLoading || !store) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  return (
    <AppShell>
      <Link href="/stores" className="text-sm text-brand-600 hover:underline">
        ← Zpět na prodejny
      </Link>

      <div className="mb-6 mt-3 flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <h1 className="text-lg font-semibold">{store.name}</h1>
          <StatusBadge status={store.is_active ? "ACTIVE" : "INACTIVE"} />
          <ModeBadge mode={store.dispatch_mode} />
        </div>
        {!editing && canWrite && (
          <div className="flex gap-2">
            <button
              onClick={startEdit}
              className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600"
            >
              Upravit
            </button>
            <button
              onClick={openDelete}
              className="rounded-lg border border-red-300 px-4 py-2 text-sm font-medium text-red-600 hover:bg-red-50"
            >
              Smazat prodejnu
            </button>
          </div>
        )}
      </div>

      {notice && <p className="mb-4 rounded-md bg-green-50 px-3 py-2 text-sm text-green-700">{notice}</p>}

      {/* 8A-2B-11: režim prodejny (odznak + přepínač pro správce) a odkazy na porovnání s pokladnou / evidenci. */}
      {!editing && <StoreModeControl storeId={storeId} />}
      {!editing && (
        <div className="mb-6 flex flex-wrap gap-x-5 gap-y-1 text-sm" data-testid="store-price-links">
          <Link href={`/stores/${storeId}/pos-comparison`} className="text-brand-700 hover:underline">Porovnání s pokladnou</Link>
          {isAdmin && (
            <Link href={`/stores/${storeId}/price-evidence`} className="text-brand-700 hover:underline">
              Cenová evidence (export důkazu)
            </Link>
          )}
        </div>
      )}

      {/* 8A-2B-9: provozní souhrn (health, čítače s odkazy na seznam ESL, gateway, incidenty, čekající operace). */}
      {!editing && <StoreSummaryPanel storeId={storeId} />}

      {editing && form ? (
        <div className="mb-8">
          <StoreForm
            values={form}
            onChange={setForm}
            showIsActive
            submitting={saving}
            submitLabel="Uložit změny"
            error={formError}
            onSubmit={handleSave}
            onCancel={() => {
              setEditing(false);
              setFormError(null);
            }}
          />
        </div>
      ) : (
        <dl className="mb-8 grid grid-cols-1 gap-x-8 gap-y-3 rounded-xl border border-gray-200 bg-white p-5 text-sm md:grid-cols-2">
          <div>
            <dt className="text-xs text-gray-500">Externí ID</dt>
            <dd className="text-gray-800">{store.external_id || "—"}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">Adresa</dt>
            <dd className="text-gray-800">{store.address || "—"}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">Město</dt>
            <dd className="text-gray-800">{store.city || "—"}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">Region</dt>
            <dd className="text-gray-800">{store.region || "—"}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">PSČ</dt>
            <dd className="text-gray-800">{store.postal_code || "—"}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">GPS (lat, lng)</dt>
            <dd className="text-gray-800">{formatGps(store)}</dd>
          </div>
          <div>
            <dt className="text-xs text-gray-500">Stav</dt>
            <dd className="text-gray-800">{store.is_active ? "Aktivní" : "Neaktivní"}</dd>
          </div>
        </dl>
      )}

      <section className="rounded-xl border border-gray-200 bg-white p-5">
        <h2 className="mb-1 text-sm font-semibold text-gray-700">Umístění v prodejně</h2>
        <p className="mb-4 text-xs text-gray-500">
          Oddělení → Ulička → Regál → Pozice. Rozbalte větev pro zobrazení a správu jejích položek.
        </p>
        <LocationTree storeId={store.id} storeName={store.name} canWrite={canWrite} />
      </section>

      <ConfirmDialog
        open={deleteOpen}
        title={`Smazat prodejnu „${store.name}“?`}
        confirmLabel="Ano, smazat prodejnu"
        submittingLabel="Mažu…"
        submitting={deleteBusy || deactivating}
        error={deleteError}
        onConfirm={handleDelete}
        onCancel={() => setDeleteOpen(false)}
        footer={
          deleteConflict && store.is_active ? (
            <div className="mb-4 rounded-md border border-amber-200 bg-amber-50 px-3 py-2 text-sm text-amber-800">
              <p className="mb-2">
                Bezpečná alternativa: prodejnu můžete místo smazání deaktivovat. Data a vazby zůstanou zachována.
              </p>
              <button
                onClick={handleDeactivate}
                disabled={deactivating}
                className="rounded-lg border border-amber-400 bg-white px-3 py-1.5 text-xs font-medium text-amber-800 hover:bg-amber-100 disabled:opacity-40"
              >
                {deactivating ? "Deaktivuji…" : "Deaktivovat prodejnu"}
              </button>
            </div>
          ) : null
        }
      >
        <p>Smazat lze pouze prázdnou prodejnu. Backend smazání odmítne (409), pokud na ni odkazují:</p>
        <ul className="list-disc pl-5">
          <li>ESL zařízení přiřazená k prodejně,</li>
          <li>location hierarchie (oddělení a pod nimi uličky, regály, pozice),</li>
          <li>kampaně, do kterých je prodejna zařazena,</li>
          <li>uživatelé přiřazení k prodejně.</li>
        </ul>
        <p className="text-xs text-gray-500">
          Nic se nemaže automaticky ani kaskádově. Mazání je nevratné.
        </p>
      </ConfirmDialog>
    </AppShell>
  );
}
