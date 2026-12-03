"use client";

import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StoreMultiSelect from "@/components/StoreMultiSelect";
import { apiFetch } from "@/lib/api";
import UserPrivacyActions from "@/components/UserPrivacyActions";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { ManagedUser, RoleSummary, Store } from "@/types";

const usersFetcher = (path: string) => apiFetch<ManagedUser[]>(path);
const rolesFetcher = (path: string) => apiFetch<RoleSummary[]>(path);
const storesFetcher = (path: string) => apiFetch<Store[]>(path);

// Detail response (GET /api/users/{id}, app/schemas/users.py::UserOut) obsahuje
// store_ids navíc oproti list response (UserListOut) — viz READ-ONLY audit
// nálezu "chybějící store assignment". Lokální typ, aby se neměnil sdílený
// ManagedUser (ten odpovídá list shape, kde store_ids skutečně chybí).
type UserDetail = ManagedUser & { store_ids: string[] };

// STORE ASSIGNMENT (User.stores/store_ids) a RBAC ROLE jsou dvě oddělené věci
// (viz READ-ONLY analýza "změna významu store assignment"): store_ids je
// organizační přiřazení uživatele k prodejně/prodejnám, platné a viditelné pro
// JAKOUKOLI roli — backend (app/schemas/users.py, app/api/routes/users.py)
// to nijak neomezuje. `STORE_SCOPED_ROLE_NAMES` se v tomto souboru používá
// VÝHRADNĚ k určení, pro které role je store assignment RBAC-POVINNÝ (musí
// mít >=1 prodejnu, jinak by byly funkčně uzamčené podle require_store_access/
// get_store_scope_ids v app/core/deps.py) — NIKDY k řízení viditelnosti,
// filtrování nebo zobrazení store_ids samotných. Název role (ne UUID) je
// stejný identifikátor, jaký backend používá v ROLE_PERMISSION_MAP (app/seed.py).
const STORE_SCOPED_ROLE_NAMES = new Set(["STORE_MANAGER", "STORE_OPERATOR"]);

interface NewUserForm {
  email: string;
  password: string;
  full_name: string;
  role_id: string;
  store_ids: string[];
}

const EMPTY_FORM: NewUserForm = { email: "", password: "", full_name: "", role_id: "", store_ids: [] };

/**
 * B5 — Minimální správa uživatelů (nový admin/settings screen, žádný
 * redesign existujícího UI). Backend (`/api/users`, `/api/roles`,
 * viz app/api/routes/users.py) je jediná skutečná autorita — require_permission
 * (USER_MANAGE) vrátí 403 komukoliv jinému, i kdyby na tuto stránku dorazil
 * ručně přes URL (proto níže i redirect pro ne-admina).
 */
export default function AdminUsersPage() {
  const { isAdmin, user: me, isLoading: meLoading } = useCurrentUser();
  const { data: users, isLoading, mutate } = useSWR("/api/users", usersFetcher);
  const { data: roles } = useSWR("/api/roles", rolesFetcher);
  const {
    data: stores,
    error: storesError,
    isLoading: storesLoading,
  } = useSWR("/api/stores", storesFetcher, { shouldRetryOnError: false });
  const [form, setForm] = useState<NewUserForm>(EMPTY_FORM);
  const [showForm, setShowForm] = useState(false);
  const [busyId, setBusyId] = useState<string | null>(null);
  // SEC-PROD-3: dočasné heslo z admin resetu — jen v paměti této stránky, zobrazené jednou.
  const [resetResult, setResetResult] = useState<{ email: string; password: string } | null>(null);
  const [error, setError] = useState<string | null>(null);

  // Store assignment pro EDIT (existující uživatel) — otevírá se per-řádek,
  // vždy načteno čerstvě z GET /api/users/{id} (UserListOut store_ids nemá,
  // viz READ-ONLY audit nález — nikdy se store_ids neinferuje ze seznamu).
  const [editingStoresUserId, setEditingStoresUserId] = useState<string | null>(null);
  const [editStoreIds, setEditStoreIds] = useState<string[]>([]);
  const [editStoresLoading, setEditStoresLoading] = useState(false);
  const [editStoresSaving, setEditStoresSaving] = useState(false);
  const [editStoresError, setEditStoresError] = useState<string | null>(null);
  // Rozpracovaná změna role z inline řádkového selectu, čekající na potvrzení
  // >=1 prodejny (viz handleRoleSelectChange/saveStores níže) — kritická
  // oprava role-change workflow zjištěná statickou analýzou.
  const [pendingRoleChange, setPendingRoleChange] = useState<{ id: string; name: string } | null>(null);

  // Hlavní filtr uživatelů podle prodejny + role (provozní pohled "kdo je na
  // téhle prodejně"). Filtrování probíhá čistě klientsky nad `users`, který
  // `GET /api/users` už teď vrací se `store_ids` (viz UserListOut) — žádný
  // nový request. Prázdný řetězec = "Všechny prodejny" / "Všechny role".
  const [storeFilterId, setStoreFilterId] = useState("");
  const [roleFilterId, setRoleFilterId] = useState("");

  const selectedRoleName = roles?.find((r) => r.id === form.role_id)?.name;
  // Jen pro validaci ">=1 prodejna povinná" (viz handleCreate/saveStores) —
  // NIKDY pro viditelnost store selectoru/editoru, ta je pro všechny role.
  const formStoreRequired = selectedRoleName ? STORE_SCOPED_ROLE_NAMES.has(selectedRoleName) : false;

  // Store filtr = čistě organizační přiřazení (store_ids), nezávislé na roli.
  // "Brno + Všechny role" tedy zobrazí TENANT_ADMIN/STORE_MANAGER/
  // STORE_OPERATOR/READ_ONLY, pokud mají Brno ve store_ids — role filtr se
  // aplikuje NAD tímto výsledkem stejně jako dřív.
  const filteredUsers = users?.filter((u) => {
    if (storeFilterId && !u.store_ids.includes(storeFilterId)) return false;
    if (roleFilterId && u.role.id !== roleFilterId) return false;
    return true;
  });

  const selectedStoreName = stores?.find((s) => s.id === storeFilterId)?.name;
  const selectedRoleFilterName = roles?.find((r) => r.id === roleFilterId)?.name;

  function resetFilters() {
    setStoreFilterId("");
    setRoleFilterId("");
  }

  // Sloupec "Prodejny" zobrazuje skutečné organizační store_ids pro
  // JAKOUKOLI roli (STORE ASSIGNMENT != RBAC ROLE) — role zde nehraje roli.
  function storesLabel(u: ManagedUser): string {
    if (u.store_ids.length === 0) {
      return "—";
    }
    const names = u.store_ids.map((id) => stores?.find((s) => s.id === id)?.name).filter(Boolean);
    return names.length > 0 ? names.join(", ") : "—";
  }

  // Změna role v ještě neodeslaném CREATE formuláři sama o sobě nesmí mazat
  // vybrané store_ids — store assignment je organizační a nezávislý na roli
  // (viz STORE_SCOPED_ROLE_NAMES komentář výše). Admin může vybrat STORE_MANAGER
  // + Brno a pak přepnout na READ_ONLY/TENANT_ADMIN, Brno zůstává vybrané.
  function handleRoleSelect(roleId: string) {
    setForm((f) => ({ ...f, role_id: roleId }));
  }

  async function handleCreate() {
    setError(null);
    if (!form.email || !form.password || !form.role_id) {
      setError("Vyplňte e-mail, heslo a roli.");
      return;
    }
    if (formStoreRequired && form.store_ids.length === 0) {
      setError("Vyberte alespoň jednu prodejnu.");
      return;
    }
    try {
      await apiFetch("/api/users", { method: "POST", body: JSON.stringify(form) });
      setForm(EMPTY_FORM);
      setShowForm(false);
      mutate();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Vytvoření uživatele selhalo");
    }
  }

  async function openStoreEditor(user: ManagedUser, pendingRole?: { id: string; name: string }) {
    setEditStoresError(null);
    setEditingStoresUserId(user.id);
    setEditStoreIds([]);
    setPendingRoleChange(pendingRole ?? null);
    setEditStoresLoading(true);
    try {
      const detail = await apiFetch<UserDetail>(`/api/users/${user.id}`);
      setEditStoreIds(detail.store_ids);
    } catch (err) {
      setEditStoresError(err instanceof Error ? err.message : "Načtení prodejen selhalo");
    } finally {
      setEditStoresLoading(false);
    }
  }

  function closeStoreEditor() {
    // Zrušení nesmí nic uložit — role i store_ids zůstávají přesně tak, jak
    // byly persistované předtím (žádný PATCH proběhl).
    setEditingStoresUserId(null);
    setEditStoresError(null);
    setPendingRoleChange(null);
  }

  async function saveStores(user: ManagedUser) {
    const targetRoleName = pendingRoleChange ? pendingRoleChange.name : user.role.name;
    if (STORE_SCOPED_ROLE_NAMES.has(targetRoleName) && editStoreIds.length === 0) {
      setEditStoresError("Vyberte alespoň jednu prodejnu.");
      return;
    }
    setEditStoresError(null);
    setEditStoresSaving(true);
    try {
      // Kritická oprava: pokud tato úprava potvrzuje ROZPRACOVANOU změnu role
      // (pendingRoleChange), role_id a store_ids se pošlou v JEDNOM PATCH
      // requestu — backend (app/api/routes/users.py::update_user) je aplikuje
      // ve stejné transakci/commitu, takže nikdy nevznikne persistovaný
      // mezistav "STORE_MANAGER/STORE_OPERATOR se store_ids=[]".
      const payload: { store_ids: string[]; role_id?: string } = { store_ids: editStoreIds };
      if (pendingRoleChange) {
        payload.role_id = pendingRoleChange.id;
      }
      await apiFetch(`/api/users/${user.id}`, { method: "PATCH", body: JSON.stringify(payload) });
      setEditingStoresUserId(null);
      setPendingRoleChange(null);
      mutate();
    } catch (err) {
      setEditStoresError(err instanceof Error ? err.message : "Uložení prodejen selhalo");
    } finally {
      setEditStoresSaving(false);
    }
  }

  // Používá se JEN pro přechod na tenant-wide roli (viz handleRoleSelectChange
  // níže — store-scoped cíl jde přes openStoreEditor/saveStores výše, kde je
  // store assignment RBAC-povinný). Backend (app/api/routes/users.py::update_user)
  // PATCH jen s {role_id} pole store_ids vůbec nemění (`"store_ids" in changes`
  // je False, když klíč není v payloadu) — existující organizační store
  // assignment tedy zůstává zachovaný přesně podle nového business modelu
  // (STORE ASSIGNMENT != RBAC ROLE). RBAC oprávnění TENANT_ADMIN/SUPER_ADMIN/
  // READ_ONLY zůstávají beze změny tenant-wide (require_store_access/
  // get_store_scope_ids v app/core/deps.py tyto role bypassují bez ohledu
  // na store_ids) — organizační přiřazení jim žádná nová oprávnění nepřidává.
  async function handleRoleChange(userId: string, roleId: string) {
    setBusyId(userId);
    setError(null);
    try {
      await apiFetch(`/api/users/${userId}`, { method: "PATCH", body: JSON.stringify({ role_id: roleId }) });
      mutate();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Změna role selhala");
    } finally {
      setBusyId(null);
    }
  }

  // Kritická oprava role-change workflow (READ-ONLY analýza searchable store
  // selectoru): `handleRoleChange` výše posílá PATCH jen s {role_id}. Pro
  // přechod NA store-scoped roli (STORE_MANAGER/STORE_OPERATOR) by to bez
  // potvrzení store_ids mohlo uložit funkčně uzamčený účet. Pro tento cílový
  // typ role se PATCH neodešle hned — otevře se stejný store-editor panel
  // jako "Upravit prodejny", s rozpracovanou změnou role; role_id a store_ids
  // se uloží atomicky v jednom PATCH až po potvrzení >=1 prodejny
  // (viz saveStores). Přechod na tenant-wide roli je beze změny — jde
  // okamžitě přes handleRoleChange.
  function handleRoleSelectChange(user: ManagedUser, roleId: string) {
    if (roleId === user.role.id) return;
    const roleName = roles?.find((r) => r.id === roleId)?.name;
    if (roleName && STORE_SCOPED_ROLE_NAMES.has(roleName)) {
      openStoreEditor(user, { id: roleId, name: roleName });
    } else {
      handleRoleChange(user.id, roleId);
    }
  }

  async function handleResetPassword(user: ManagedUser) {
    if (!confirm(`Opravdu resetovat heslo uživatele ${user.email}? Bude odhlášen ze všech zařízení a při příštím přihlášení si musí nastavit nové heslo.`)) return;
    setBusyId(user.id);
    setError(null);
    setResetResult(null);
    try {
      const res = await apiFetch<{ temporary_password: string }>(`/api/users/${user.id}/reset-password`, { method: "POST" });
      setResetResult({ email: user.email, password: res.temporary_password });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Reset hesla selhal");
    } finally {
      setBusyId(null);
    }
  }

  async function handleToggleActive(user: ManagedUser) {
    setBusyId(user.id);
    setError(null);
    try {
      await apiFetch(`/api/users/${user.id}`, { method: "PATCH", body: JSON.stringify({ is_active: !user.is_active }) });
      mutate();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Změna stavu selhala");
    } finally {
      setBusyId(null);
    }
  }

  if (meLoading) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  if (!isAdmin) {
    // Backend by request stejně zamítl 403 — tohle je jen srozumitelná zpráva
    // místo prázdné/rozbité stránky, kdyby sem ne-admin dorazil přímým odkazem.
    return (
      <AppShell>
        <p className="text-sm text-gray-500">Tato stránka je dostupná pouze administrátorům tenantu.</p>
      </AppShell>
    );
  }

  return (
    <AppShell>
      <div className="mb-6 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Uživatelé</h1>
        <button
          onClick={() => setShowForm((v) => !v)}
          className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600"
        >
          {showForm ? "Zrušit" : "Přidat uživatele"}
        </button>
      </div>

      {error && <p className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{error}</p>}
      {resetResult && (
        <div role="status" className="mb-4 rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-sm text-amber-900">
          <p>
            Dočasné heslo pro <span className="font-medium">{resetResult.email}</span> (zobrazí se jen jednou, předejte ho
            bezpečně; uživatel si ho musí po přihlášení změnit):
          </p>
          <p className="mt-1 font-mono text-base" data-testid="temporary-password">{resetResult.password}</p>
          <button onClick={() => setResetResult(null)} className="mt-2 text-xs font-medium text-amber-800 hover:underline">
            Skrýt
          </button>
        </div>
      )}

      {showForm && (
        <div className="mb-6 grid grid-cols-4 gap-3 rounded-xl border border-gray-200 bg-white p-4">
          <input
            placeholder="E-mail"
            value={form.email}
            onChange={(e) => setForm((f) => ({ ...f, email: e.target.value }))}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          />
          <input
            placeholder="Jméno"
            value={form.full_name}
            onChange={(e) => setForm((f) => ({ ...f, full_name: e.target.value }))}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          />
          <input
            placeholder="Heslo (min. 12 znaků, max. 72 bajtů)"
            type="password"
            value={form.password}
            onChange={(e) => setForm((f) => ({ ...f, password: e.target.value }))}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          />
          <select
            value={form.role_id}
            onChange={(e) => handleRoleSelect(e.target.value)}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Vyberte roli…</option>
            {roles?.map((r) => (
              <option key={r.id} value={r.id}>{r.name}</option>
            ))}
          </select>

          {form.role_id && (
            <div className="col-span-4">
              <p className="mb-2 text-sm font-medium text-gray-700">
                Prodejny{formStoreRequired ? " (povinné)" : " (volitelné)"}
              </p>
              {storesLoading && <p className="text-xs text-gray-400">Načítám prodejny…</p>}
              {storesError && <p className="text-xs text-red-600">Nepodařilo se načíst seznam prodejen.</p>}
              {stores && (
                <StoreMultiSelect
                  stores={stores}
                  selectedIds={form.store_ids}
                  onChange={(ids) => setForm((f) => ({ ...f, store_ids: ids }))}
                />
              )}
            </div>
          )}

          <button
            onClick={handleCreate}
            className="col-span-4 rounded-md bg-brand-500 px-3 py-2 text-sm font-medium text-white hover:bg-brand-600"
          >
            Vytvořit uživatele
          </button>
        </div>
      )}

      <div className="mb-4 flex flex-wrap items-end gap-3 rounded-xl border border-gray-200 bg-white p-4">
        <div>
          <label className="mb-1 block text-xs font-medium text-gray-500">Prodejna</label>
          <select
            value={storeFilterId}
            onChange={(e) => setStoreFilterId(e.target.value)}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Všechny prodejny</option>
            {stores?.map((s) => (
              <option key={s.id} value={s.id}>{s.name}</option>
            ))}
          </select>
        </div>
        <div>
          <label className="mb-1 block text-xs font-medium text-gray-500">Role</label>
          <select
            value={roleFilterId}
            onChange={(e) => setRoleFilterId(e.target.value)}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm"
          >
            <option value="">Všechny role</option>
            {roles?.map((r) => (
              <option key={r.id} value={r.id}>{r.name}</option>
            ))}
          </select>
        </div>
        {(storeFilterId || roleFilterId) && (
          <button
            onClick={resetFilters}
            className="rounded-md border border-gray-300 px-3 py-2 text-sm text-gray-600 hover:bg-gray-50"
          >
            Zrušit filtry
          </button>
        )}
        <div className="ml-auto text-sm text-gray-600">
          {storeFilterId && <span className="font-medium text-gray-800">{selectedStoreName}{" — "}</span>}
          {roleFilterId ? `${selectedRoleFilterName}: ${filteredUsers?.length ?? 0}` : `Celkem: ${filteredUsers?.length ?? 0}`}
        </div>
      </div>

      <div className="max-h-[70vh] overflow-auto rounded-xl border border-gray-200 bg-white">
        <table className="w-full text-sm">
          <thead className="sticky top-0 z-10 bg-gray-50 text-left text-xs uppercase text-gray-500 shadow-sm">
            <tr>
              <th className="px-4 py-3">Jméno</th>
              <th className="px-4 py-3">E-mail</th>
              <th className="px-4 py-3">Role</th>
              <th className="px-4 py-3">Prodejny</th>
              <th className="px-4 py-3">Stav</th>
              <th className="px-4 py-3">Vytvořen</th>
              <th className="px-4 py-3" />
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {isLoading && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={7}>Načítám…</td>
              </tr>
            )}
            {!isLoading && filteredUsers?.length === 0 && (
              <tr>
                <td className="px-4 py-4 text-gray-400" colSpan={7}>Žádný uživatel neodpovídá filtru.</td>
              </tr>
            )}
            {filteredUsers?.map((u) => (
              <tr key={u.id}>
                <td className="px-4 py-3 font-medium">{u.full_name || "—"}</td>
                <td className="px-4 py-3 text-gray-500">{u.email}</td>
                <td className="px-4 py-3">
                  <select
                    value={u.role.id}
                    disabled={busyId === u.id}
                    onChange={(e) => handleRoleSelectChange(u, e.target.value)}
                    className="rounded-md border border-gray-300 px-2 py-1 text-xs"
                  >
                    {roles?.map((r) => (
                      <option key={r.id} value={r.id}>{r.name}</option>
                    ))}
                  </select>
                </td>
                <td className="px-4 py-3">
                  {editingStoresUserId === u.id ? (
                    <div className="min-w-[16rem] space-y-2">
                      {pendingRoleChange && (
                        <p className="text-xs font-medium text-amber-600">
                          Potvrďte prodejny pro změnu role na {pendingRoleChange.name}:
                        </p>
                      )}
                      {editStoresLoading && <p className="text-xs text-gray-400">Načítám…</p>}
                      {!editStoresLoading && (
                        <>
                          {storesError && (
                            <p className="text-xs text-red-600">Nepodařilo se načíst prodejny.</p>
                          )}
                          {stores && (
                            <StoreMultiSelect stores={stores} selectedIds={editStoreIds} onChange={setEditStoreIds} />
                          )}
                        </>
                      )}
                      {editStoresError && <p className="text-xs text-red-600">{editStoresError}</p>}
                      <div className="flex gap-2">
                        <button
                          onClick={() => saveStores(u)}
                          disabled={editStoresSaving || editStoresLoading}
                          className="rounded-md bg-brand-500 px-2 py-1 text-xs font-medium text-white hover:bg-brand-600 disabled:opacity-40"
                        >
                          {editStoresSaving ? "Ukládám…" : "Uložit"}
                        </button>
                        <button
                          onClick={closeStoreEditor}
                          disabled={editStoresSaving}
                          className="rounded-md border border-gray-300 px-2 py-1 text-xs text-gray-600 hover:bg-gray-50 disabled:opacity-40"
                        >
                          Zrušit
                        </button>
                      </div>
                    </div>
                  ) : (
                    // Store editor je dostupný pro VŠECHNY role (organizační
                    // přiřazení != RBAC) — povinnost >=1 prodejny se řeší jen
                    // uvnitř saveStores/handleRoleSelectChange pro STORE_MANAGER/
                    // STORE_OPERATOR, nikdy zde na úrovni viditelnosti.
                    <div className="space-y-1">
                      <p className="text-xs text-gray-700">{storesLabel(u)}</p>
                      <button
                        onClick={() => openStoreEditor(u)}
                        className="text-xs font-medium text-brand-600 hover:underline"
                      >
                        Upravit prodejny
                      </button>
                    </div>
                  )}
                </td>
                <td className="px-4 py-3">
                  <span
                    className={`rounded-full px-2 py-0.5 text-xs font-medium ${
                      u.is_active ? "bg-green-100 text-green-700" : "bg-gray-100 text-gray-500"
                    }`}
                  >
                    {u.is_active ? "Aktivní" : "Neaktivní"}
                  </span>
                </td>
                <td className="px-4 py-3 text-gray-500">{new Date(u.created_at).toLocaleDateString("cs-CZ")}</td>
                <td className="px-4 py-3">
                  <button
                    onClick={() => handleToggleActive(u)}
                    disabled={busyId === u.id}
                    className="rounded-md border border-gray-300 px-3 py-1 text-xs font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
                  >
                    {u.is_active ? "Deaktivovat" : "Aktivovat"}
                  </button>
                  {me?.id !== u.id && (
                    <button
                      onClick={() => handleResetPassword(u)}
                      disabled={busyId === u.id}
                      aria-label={`Resetovat heslo uživatele ${u.email}`}
                      className="ml-2 rounded-md border border-amber-300 px-3 py-1 text-xs font-medium text-amber-800 hover:bg-amber-50 disabled:opacity-40"
                    >
                      Resetovat heslo
                    </button>
                  )}
                  {me?.id !== u.id && <UserPrivacyActions user={u} onChanged={() => void mutate()} />}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </AppShell>
  );
}
