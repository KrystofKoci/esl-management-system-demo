"use client";

import { useEffect, useRef, useState, useId } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { Store, Product, ESLDevice, ESLDevicePage } from "@/types";

// PERF-2B: "Vybrat ze seznamu" = jedna serverem filtrovaná stránka (ne celý seznam tenantu).
const DEVICE_LIST_LIMIT = 50;
const devicePageFetcher = (path: string) => apiFetch<ESLDevicePage>(path);

interface LocationItem {
  id: string;
  name?: string;
  label?: string;
}

export default function AssignESLPage() {
  // RBAC frontend enforcement: READ_ONLY nemá ESL_ASSIGN (viz
  // app/seed.py::ROLE_PERMISSION_MAP) — stejný `isReadOnly` z useCurrentUser,
  // jaký už esl/[id]/page.tsx používá k skrytí zápisových akcí. Backend
  // (require_permission(ESL_ASSIGN)) zůstává jedinou skutečnou autoritou;
  // vyhledávání/procházení ESL (čisté GET) zůstává READ_ONLY dostupné.
  const { isReadOnly } = useCurrentUser();

  const [stores, setStores] = useState<Store[]>([]);
  const [storeId, setStoreId] = useState("");

  const [departments, setDepartments] = useState<LocationItem[]>([]);
  const [departmentId, setDepartmentId] = useState("");

  const [aisles, setAisles] = useState<LocationItem[]>([]);
  const [aisleId, setAisleId] = useState("");

  const [shelves, setShelves] = useState<LocationItem[]>([]);
  const [shelfId, setShelfId] = useState("");

  const [positions, setPositions] = useState<LocationItem[]>([]);
  const [positionId, setPositionId] = useState("");

  const [hardwareId, setHardwareId] = useState("");
  const [foundDevice, setFoundDevice] = useState<ESLDevice | null>(null);
  const [deviceError, setDeviceError] = useState<string | null>(null);
  // Scanner ergonomie (scan -> hardware_id -> Enter): pole musí být focusnuté
  // hned po otevření stránky a znovu po neúspěšném lookupu, aby obsluha mohla
  // hned skenovat další štítek bez dotyku myši/klávesnice.
  const hardwareInputRef = useRef<HTMLInputElement>(null);

  // "Vybrat ze seznamu" — nad GET /api/esl (stránkovaný, PERF-2B). Server sám vrací jen
  // zařízení v RBAC/store scope volajícího (viz _store_scope_read_filter v
  // app/api/routes/esl.py) a filtruje (prodejna, volné/přiřazené, hledání) PŘED stránkováním,
  // takže se nikdy nestahuje celý seznam tenantu a STORE_MANAGER/STORE_OPERATOR tímto
  // seznamem nemohou získat přístup mimo své prodejny.
  const [showDeviceList, setShowDeviceList] = useState(false);
  const [deviceListFilter, setDeviceListFilter] = useState<"ALL" | "FREE" | "ASSIGNED">("ALL");
  const [deviceListQuery, setDeviceListQuery] = useState("");
  const [deviceListSearch, setDeviceListSearch] = useState("");
  // Filtr prodejny pro "Vybrat ze seznamu" — schválně SAMOSTATNÝ state od `storeId`
  // výše (ten řídí lokační kaskádu Prodejna->Oddělení->...->Pozice pro samotné
  // přiřazení). Sdílet jeden state by měnilo kaskádu jen kvůli procházení
  // seznamu zařízení, což jsou dva nezávislé účely. Options bere ze stejného
  // již načteného `stores` (žádný nový fetch) — GET /api/stores je RBAC-scoped,
  // takže se tu nikdy neobjeví prodejna mimo scope volajícího.
  const [deviceListStoreId, setDeviceListStoreId] = useState("");

  useEffect(() => {
    const t = setTimeout(() => setDeviceListSearch(deviceListQuery.trim()), 300);
    return () => clearTimeout(t);
  }, [deviceListQuery]);

  const deviceListParams = new URLSearchParams({ limit: String(DEVICE_LIST_LIMIT) });
  if (deviceListStoreId) deviceListParams.set("store_id", deviceListStoreId);
  if (deviceListFilter !== "ALL") deviceListParams.set("assigned", deviceListFilter === "ASSIGNED" ? "true" : "false");
  if (deviceListSearch) deviceListParams.set("q", deviceListSearch);
  // Seznam se načte až po otevření panelu (null klíč = žádný request).
  const { data: devicePage, isLoading: devicesLoading } = useSWR(
    showDeviceList ? `/api/esl?${deviceListParams.toString()}` : null, devicePageFetcher,
    { keepPreviousData: true, shouldRetryOnError: false },
  );
  const deviceList = devicePage?.items ?? [];

  const [productQuery, setProductQuery] = useState("");
  const [products, setProducts] = useState<Product[]>([]);
  const [selectedProduct, setSelectedProduct] = useState<Product | null>(null);

  const [status, setStatus] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<Store[]>("/api/stores").then(setStores).catch(() => {});
  }, []);

  useEffect(() => {
    setDepartments([]); setDepartmentId("");
    setAisles([]); setAisleId("");
    setShelves([]); setShelfId("");
    setPositions([]); setPositionId("");
    if (storeId) {
      apiFetch<LocationItem[]>(`/api/locations/stores/${storeId}/departments`).then(setDepartments).catch(() => {});
    }
  }, [storeId]);

  useEffect(() => {
    setAisles([]); setAisleId("");
    setShelves([]); setShelfId("");
    setPositions([]); setPositionId("");
    if (departmentId) {
      apiFetch<LocationItem[]>(`/api/locations/departments/${departmentId}/aisles`).then(setAisles).catch(() => {});
    }
  }, [departmentId]);

  useEffect(() => {
    setShelves([]); setShelfId("");
    setPositions([]); setPositionId("");
    if (aisleId) {
      apiFetch<LocationItem[]>(`/api/locations/aisles/${aisleId}/shelves`).then(setShelves).catch(() => {});
    }
  }, [aisleId]);

  useEffect(() => {
    setPositions([]); setPositionId("");
    if (shelfId) {
      apiFetch<LocationItem[]>(`/api/locations/shelves/${shelfId}/positions`).then(setPositions).catch(() => {});
    }
  }, [shelfId]);

  useEffect(() => {
    hardwareInputRef.current?.focus();
  }, []);

  // Název přiřazeného produktu nese přímo odpověď GET /api/esl i lookupu (PERF-2B souhrn produktu).
  function productLabel(d: ESLDevice): string {
    return d.product_name || "Přiřazený produkt";
  }

  async function handleFindDevice() {
    setDeviceError(null);
    setFoundDevice(null);
    const wanted = hardwareId.trim();
    if (!wanted) return;
    try {
      // Scanner/přesné ID: indexovaná přesná shoda (1 řádek). Teprve když nic, dosavadní
      // částečný lookup (hardware ID / EAN / název produktu, case-insensitive).
      const exactPage = await apiFetch<ESLDevicePage>(`/api/esl?hardware_id=${encodeURIComponent(wanted)}&limit=1`);
      if (exactPage.items[0]) {
        setFoundDevice(exactPage.items[0]);
        return;
      }
      const results = await apiFetch<ESLDevice[]>(`/api/esl/search/lookup?q=${encodeURIComponent(wanted)}`);
      const exact = results.find((d) => d.hardware_id.toLowerCase() === wanted.toLowerCase()) || results[0];
      if (!exact) {
        setDeviceError("ESL s tímto ID nebylo nalezeno.");
        hardwareInputRef.current?.focus();
        return;
      }
      setFoundDevice(exact);
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Vyhledání selhalo");
      hardwareInputRef.current?.focus();
    }
  }

  function selectDeviceFromList(d: ESLDevice) {
    setDeviceError(null);
    setFoundDevice(d);
    setHardwareId(d.hardware_id);
    setShowDeviceList(false);
  }

  async function handleProductSearch() {
    if (!productQuery.trim()) return;
    const results = await apiFetch<Product[]>(`/api/products?q=${encodeURIComponent(productQuery.trim())}`);
    setProducts(results);
  }

  async function handleAssign() {
    if (!foundDevice || !selectedProduct) return;
    setStatus("Přiřazuji…");
    try {
      await apiFetch(`/api/esl/${foundDevice.id}/assign`, {
        method: "POST",
        body: JSON.stringify({
          product_id: selectedProduct.id,
          shelf_position_id: positionId || null,
        }),
      });
      setStatus(`Hotovo — ${foundDevice.hardware_id} přiřazeno k „${selectedProduct.name}“ a aktualizace odeslána.`);
      setFoundDevice(null);
      setHardwareId("");
      setSelectedProduct(null);
      setProducts([]);
    } catch (err) {
      setStatus(err instanceof Error ? `Chyba: ${err.message}` : "Přiřazení selhalo");
    }
  }

  const currentStore = stores.find((s) => s.id === storeId);

  return (
    <AppShell>
      <h1 className="mb-1 text-lg font-semibold">Přiřadit ESL k produktu</h1>
      <p className="mb-6 text-sm text-gray-500">
        Flow: Prodejna → Oddělení → Ulička → Regál → Pozice → ESL → Produkt
      </p>

      <div className="grid grid-cols-2 gap-6">
        <div className="space-y-4 rounded-xl border border-gray-200 bg-white p-5">
          <h2 className="text-sm font-semibold text-gray-700">1. Lokace (volitelné, upřesní pozici)</h2>

          <LocationSelect label="Prodejna" value={storeId} onChange={setStoreId}
            options={stores.map((s) => ({ id: s.id, label: s.name }))} />
          {storeId && (
            <LocationSelect label="Oddělení" value={departmentId} onChange={setDepartmentId}
              options={departments.map((d) => ({ id: d.id, label: d.name || "" }))} />
          )}
          {departmentId && (
            <LocationSelect label="Ulička" value={aisleId} onChange={setAisleId}
              options={aisles.map((a) => ({ id: a.id, label: a.name || "" }))} />
          )}
          {aisleId && (
            <LocationSelect label="Regál" value={shelfId} onChange={setShelfId}
              options={shelves.map((s) => ({ id: s.id, label: s.name || "" }))} />
          )}
          {shelfId && (
            <LocationSelect label="Pozice" value={positionId} onChange={setPositionId}
              options={positions.map((p) => ({ id: p.id, label: p.label || "" }))} />
          )}

          {positions.length === 0 && shelfId && (
            <p className="text-xs text-gray-400">Pro tento regál zatím nejsou zavedené pozice — lze pokračovat i bez nich.</p>
          )}
        </div>

        <div className="space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">2. ESL zařízení (ručně zadejte nebo naskenujte ID)</h2>
            <div className="flex gap-2">
              <input
                ref={hardwareInputRef}
                autoFocus
                value={hardwareId}
                onChange={(e) => setHardwareId(e.target.value)}
                onKeyDown={(e) => e.key === "Enter" && handleFindDevice()}
                aria-label="Hardware ID zařízení"
                placeholder="Naskenujte nebo zadejte hardware ID (např. SIM-DEV-0001)"
                className="flex-1 rounded-lg border border-gray-300 px-3 py-2 text-sm font-mono focus:border-brand-500 focus:outline-none"
              />
              <button onClick={handleFindDevice} className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600">
                Najít
              </button>
            </div>
            {deviceError && <p className="mt-2 text-xs text-red-600">{deviceError}</p>}
            {foundDevice && (
              <div className="mt-3 rounded-lg border border-green-200 bg-green-50 p-3 text-xs">
                <div className="font-mono font-medium">{foundDevice.hardware_id}</div>
                <div className="text-gray-500">Status: {foundDevice.status} · Baterie: {foundDevice.battery_percentage ?? "—"} %</div>
                {foundDevice.assigned_product_id && (
                  <>
                    <div className="mt-1 text-gray-700">
                      Aktuálně přiřazený produkt:{" "}
                      <span className="font-medium">{productLabel(foundDevice)}</span>
                    </div>
                    <div className="mt-1 text-amber-600">Pozor: toto ESL už má přiřazený jiný produkt — přiřazením se nahradí.</div>
                  </>
                )}
              </div>
            )}

            <div className="mt-3 border-t border-gray-100 pt-3">
              <button
                onClick={() => setShowDeviceList((v) => !v)}
                className="text-xs font-medium text-brand-600 hover:underline"
              >
                {showDeviceList ? "Skrýt seznam" : "Vybrat ze seznamu"}
              </button>

              {showDeviceList && (
                <div className="mt-3 space-y-2">
                  <div className="flex flex-wrap items-center gap-2">
                    {stores.length > 1 && (
                      <select
                        aria-label="Prodejna v seznamu zařízení"
                        value={deviceListStoreId}
                        onChange={(e) => setDeviceListStoreId(e.target.value)}
                        className="rounded-md border border-gray-300 px-2 py-1 text-xs text-gray-700"
                      >
                        <option value="">Všechny prodejny</option>
                        {stores.map((s) => (
                          <option key={s.id} value={s.id}>{s.name}</option>
                        ))}
                      </select>
                    )}
                    <div className="flex gap-1">
                      {(["ALL", "FREE", "ASSIGNED"] as const).map((f) => (
                        <button
                          key={f}
                          onClick={() => setDeviceListFilter(f)}
                          className={`rounded-md border px-2 py-1 text-xs font-medium ${
                            deviceListFilter === f
                              ? "border-brand-500 bg-brand-50 text-brand-700"
                              : "border-gray-200 text-gray-600 hover:bg-gray-50"
                          }`}
                        >
                          {f === "ALL" ? "Všechny" : f === "FREE" ? "Volné" : "Přiřazené"}
                        </button>
                      ))}
                    </div>
                    <input
                      value={deviceListQuery}
                      onChange={(e) => setDeviceListQuery(e.target.value)}
                      aria-label="Hledat zařízení v seznamu"
                      placeholder="Hledat podle hardware_id…"
                      className="min-w-0 flex-1 rounded-md border border-gray-300 px-2 py-1.5 text-sm"
                    />
                  </div>

                  <div className="max-h-64 space-y-1 overflow-y-auto rounded-md border border-gray-100 p-2">
                    {devicesLoading && !devicePage && <p className="px-1 py-1 text-xs text-gray-400">Načítám zařízení…</p>}
                    {devicePage && deviceList.length === 0 && (
                      <p className="px-1 py-1 text-xs text-gray-400">Žádné zařízení neodpovídá filtru.</p>
                    )}
                    {devicePage && devicePage.total > deviceList.length && (
                      <p className="px-1 py-1 text-xs text-gray-500" data-testid="device-list-truncated">
                        Zobrazeno {deviceList.length} z {devicePage.total} — upřesněte hledání nebo prodejnu.
                      </p>
                    )}
                    {deviceList.map((d) => (
                      <button
                        key={d.id}
                        onClick={() => selectDeviceFromList(d)}
                        className="block w-full rounded-md border border-gray-200 px-2 py-1.5 text-left text-xs hover:bg-gray-50"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-mono font-medium">{d.hardware_id}</span>
                          <StatusBadge status={d.status} />
                        </div>
                        <div className="mt-0.5 text-gray-500">
                          {d.assigned_product_id ? `Přiřazená · ${productLabel(d)}` : "Volná"}
                          {" · "}
                          {stores.find((s) => s.id === d.store_id)?.name || "bez prodejny"}
                        </div>
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>
          </div>

          {isReadOnly ? (
            <p className="rounded-xl border border-dashed border-gray-300 bg-gray-50 p-4 text-xs text-gray-400">
              Přiřazení produktu vyžaduje oprávnění, které vaše role nemá — ESL zařízení můžete nadále vyhledávat a prohlížet.
            </p>
          ) : (
            <>
              <div className="rounded-xl border border-gray-200 bg-white p-5">
                <h2 className="mb-3 text-sm font-semibold text-gray-700">3. Produkt</h2>
                <div className="flex gap-2">
                  <input
                    value={productQuery}
                    onChange={(e) => setProductQuery(e.target.value)}
                    onKeyDown={(e) => e.key === "Enter" && handleProductSearch()}
                    aria-label="Hledat produkt"
                    placeholder="Hledat podle názvu nebo EAN…"
                    className="flex-1 rounded-lg border border-gray-300 px-3 py-2 text-sm focus:border-brand-500 focus:outline-none"
                  />
                  <button onClick={handleProductSearch} className="rounded-lg border border-gray-300 px-4 py-2 text-sm hover:bg-gray-50">
                    Hledat
                  </button>
                </div>
                <div className="mt-2 max-h-48 space-y-1 overflow-y-auto">
                  {products.map((p) => (
                    <button
                      key={p.id}
                      onClick={() => setSelectedProduct(p)}
                      className={`block w-full rounded-md border px-2 py-1.5 text-left text-xs ${
                        selectedProduct?.id === p.id ? "border-brand-500 bg-brand-50" : "border-gray-200 hover:bg-gray-50"
                      }`}
                    >
                      {p.name} — {p.base_price.toFixed(2)} {p.currency} {p.ean ? `(${p.ean})` : ""}
                    </button>
                  ))}
                </div>
              </div>

              <button
                onClick={handleAssign}
                disabled={!foundDevice || !selectedProduct}
                className="w-full rounded-lg bg-brand-500 px-4 py-3 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
              >
                Přiřadit {foundDevice ? foundDevice.hardware_id : "ESL"} → {selectedProduct ? selectedProduct.name : "produkt"}
                {currentStore ? ` (${currentStore.name})` : ""}
              </button>
            </>
          )}

          {status && <p className="text-sm text-gray-600">{status}</p>}
        </div>
      </div>
    </AppShell>
  );
}

function LocationSelect({
  label, value, onChange, options,
}: {
  label: string;
  value: string;
  onChange: (v: string) => void;
  options: { id: string; label: string }[];
}) {
  const id = useId();
  return (
    <div>
      <label htmlFor={id} className="mb-1 block text-xs font-medium text-gray-500">{label}</label>
      <select
        id={id}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
      >
        <option value="">—</option>
        {options.map((o) => (
          <option key={o.id} value={o.id}>{o.label}</option>
        ))}
      </select>
    </div>
  );
}
