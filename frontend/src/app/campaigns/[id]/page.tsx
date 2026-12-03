"use client";

import { useParams, useRouter } from "next/navigation";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import ConfirmScheduleDialog from "@/components/ConfirmScheduleDialog";
import StatusBadge from "@/components/StatusBadge";
import StoreMultiSelect from "@/components/StoreMultiSelect";
import { apiFetch, ApiError } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { canWriteCampaigns } from "@/lib/campaignAccess";
import {
  formatDateTime, invalidateCampaignCaches, isoToLocalInputValue, localInputValueToIso,
  parsePromoPriceInput, PARTIAL_DECIMAL_RE,
} from "@/lib/campaignHelpers";
import { CampaignBackground, CampaignDetail, CampaignItemInput } from "@/types/campaign";
import { Product, Store } from "@/types";

const campaignFetcher = (path: string) => apiFetch<CampaignDetail>(path);
const storesFetcher = (path: string) => apiFetch<Store[]>(path);
const templatesFetcher = (path: string) => apiFetch<TemplateListEntry[]>(path);

// GET /api/esl/templates/list — rozšířeno v PROMO-3A6A o role/is_active/has_published_version.
interface TemplateListEntry {
  id: string;
  name: string;
  display_width: number;
  display_height: number;
  role: string;
  is_active: boolean;
  has_published_version: boolean;
}

const BACKGROUND_OPTIONS: { value: CampaignBackground; label: string }[] = [
  { value: "WHITE", label: "Bílé" },
  { value: "YELLOW", label: "Žluté" },
  { value: "RED", label: "Červené" },
];

// PROMO-3A6B zadání bod 17: pouze zobrazit/editovat podle skutečného schema
// (display_options je volný dict, tyto 4 klíče jsou zatím jediné se známým
// významem). "show_original_price=false může nechat statický label 'dříve'"
// je KNOWN DEBT v rendereru — neopravuje se zde (viz report).
const DISPLAY_OPTION_FIELDS: { key: string; label: string }[] = [
  { key: "show_original_price", label: "Zobrazit původní cenu" },
  { key: "show_discount", label: "Zobrazit slevu" },
  { key: "show_ean", label: "Zobrazit EAN" },
  { key: "show_validity", label: "Zobrazit platnost" },
];

export default function CampaignDetailPage() {
  const params = useParams<{ id: string }>();
  const router = useRouter();
  const { role } = useCurrentUser();
  const canWrite = canWriteCampaigns(role);

  const { data: campaign, error, mutate } = useSWR(
    `/api/promotions/campaigns/${params.id}`, campaignFetcher, { shouldRetryOnError: false },
  );
  // Stores/templates jen pro editaci — netahej je zbytečně pro čtenáře bez
  // write capability (zadání bod 20: standardní scoped GET /api/stores,
  // nic mimo scope).
  const { data: stores } = useSWR(canWrite ? "/api/stores" : null, storesFetcher, { shouldRetryOnError: false });
  const { data: templates } = useSWR(canWrite ? "/api/esl/templates/list" : null, templatesFetcher, { shouldRetryOnError: false });

  const [editMode, setEditMode] = useState(false);
  // PROMO price input UX fix: `promoPriceInput` je STRING po celou dobu
  // editace (viz campaignHelpers.ts) — ne `promo_price: number` jako
  // `CampaignItem` z API response (ten je jen pro READ-ONLY zobrazení).
  const [form, setForm] = useState<{
    name: string;
    starts_at: string;
    ends_at: string;
    background: CampaignBackground;
    template_id: string;
    display_options: Record<string, boolean>;
    stores: string[];
    items: { product_id: string; product_name: string; promoPriceInput: string }[];
  } | null>(null);
  const [productQuery, setProductQuery] = useState("");
  const [productResults, setProductResults] = useState<Product[]>([]);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [actionBusy, setActionBusy] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  // PROMO-3A6C-FIX: první kliknutí na "Naplánovat" jen OTEVŘE potvrzovací
  // dialog — skutečný schedule request odešle až jeho vlastní tlačítko.
  const [confirmScheduleOpen, setConfirmScheduleOpen] = useState(false);

  function startEdit() {
    if (!campaign) return;
    setForm({
      name: campaign.name,
      starts_at: isoToLocalInputValue(campaign.starts_at),
      ends_at: isoToLocalInputValue(campaign.ends_at),
      background: campaign.background,
      template_id: campaign.template_id || "",
      display_options: {
        show_original_price: Boolean(campaign.display_options.show_original_price),
        show_discount: Boolean(campaign.display_options.show_discount),
        show_ean: Boolean(campaign.display_options.show_ean),
        show_validity: Boolean(campaign.display_options.show_validity),
      },
      stores: campaign.stores.map((s) => s.store_id),
      items: campaign.items.map((it) => ({
        product_id: it.product_id, product_name: it.product_name, promoPriceInput: String(it.promo_price),
      })),
    });
    setSaveError(null);
    setProductQuery("");
    setProductResults([]);
    setEditMode(true);
  }

  function cancelEdit() {
    setEditMode(false);
    setForm(null);
    setSaveError(null);
  }

  async function handleProductSearch() {
    if (!productQuery.trim()) return;
    try {
      const results = await apiFetch<Product[]>(`/api/products?q=${encodeURIComponent(productQuery.trim())}`);
      setProductResults(results);
    } catch {
      setProductResults([]);
    }
  }

  function addItem(p: Product) {
    // promoPriceInput start "" (prázdné), NIKDY "0" — prázdné pole je validní
    // rozepsaný stav, "0" by vypadalo jako už zadaná (neplatná) hodnota.
    setForm((f) => {
      if (!f || f.items.some((it) => it.product_id === p.id)) return f;
      return { ...f, items: [...f.items, { product_id: p.id, product_name: p.name, promoPriceInput: "" }] };
    });
  }

  function removeItem(productId: string) {
    setForm((f) => (f ? { ...f, items: f.items.filter((it) => it.product_id !== productId) } : f));
  }

  function updateItemPriceInput(productId: string, value: string) {
    // Odmítne znak, který by nikdy nemohl být součástí čísla — jinak ulož
    // RAW string beze změny, žádné Number()/zaokrouhlení při každém keystroke
    // (viz PROMO price input UX fix, campaignHelpers.ts).
    if (value !== "" && !PARTIAL_DECIMAL_RE.test(value)) return;
    setForm((f) =>
      f ? { ...f, items: f.items.map((it) => (it.product_id === productId ? { ...it, promoPriceInput: value } : it)) } : f,
    );
  }

  async function handleSave() {
    if (!form || !campaign) return;
    // Finální/striktní validace (dodatečné zadání): prázdná/rozepsaná cena se
    // NESMÍ odeslat — na rozdíl od live psaní (kde se mezistav "", "." toleruje),
    // Uložit je moment, kdy MUSÍ být každá položka dokončené kladné číslo.
    const parsedItems = form.items.map((it) => ({ product_id: it.product_id, price: parsePromoPriceInput(it.promoPriceInput) }));
    const invalid = parsedItems.find((it) => it.price === null || it.price <= 0);
    if (invalid) {
      setSaveError("Doplňte platnou (kladnou) akční cenu u všech produktů.");
      return;
    }
    setSaving(true);
    setSaveError(null);
    try {
      const items: CampaignItemInput[] = parsedItems.map((it) => ({ product_id: it.product_id, promo_price: it.price as number }));
      const updated = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaign.id}`, {
        method: "PATCH",
        body: JSON.stringify({
          name: form.name,
          starts_at: localInputValueToIso(form.starts_at),
          ends_at: localInputValueToIso(form.ends_at),
          background: form.background,
          template_id: form.template_id || null,
          display_options: form.display_options,
          stores: form.stores,
          items,
          expected_version: campaign.version,
        }),
      });
      await mutate(updated, false);
      invalidateCampaignCaches();
      setEditMode(false);
      setForm(null);
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        // Optimistic-locking konflikt (expected_version) — zadání bod 15:
        // "nerewrite server state naslepo", žádný silent retry se starými
        // daty. Zahodíme rozpracovanou editaci a načteme aktuální stav.
        setSaveError(`${err.message} Zobrazuji aktuální data.`);
        await mutate();
        setEditMode(false);
        setForm(null);
      } else {
        setSaveError(err instanceof Error ? err.message : "Uložení selhalo");
      }
    } finally {
      setSaving(false);
    }
  }

  async function handleDelete() {
    if (!campaign) return;
    if (!confirm(`Opravdu smazat koncept „${campaign.name}“? Tuto akci nelze vrátit.`)) return;
    setActionBusy("delete");
    setActionError(null);
    try {
      await apiFetch(`/api/promotions/campaigns/${campaign.id}`, { method: "DELETE" });
      invalidateCampaignCaches();
      router.push("/campaigns");
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Smazání selhalo");
      setActionBusy(null);
    }
  }

  async function handleClone() {
    if (!campaign) return;
    setActionBusy("clone");
    setActionError(null);
    try {
      const clone = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaign.id}/clone`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      invalidateCampaignCaches();
      router.push(`/campaigns/${clone.id}`);
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Klonování selhalo");
      setActionBusy(null);
    }
  }

  // PROMO-3A6C-FIX: první kliknutí na "Naplánovat" volá TOTO — jen otevře
  // potvrzovací dialog, žádný API request.
  function openScheduleConfirm() {
    setActionError(null);
    setConfirmScheduleOpen(true);
  }

  function closeScheduleConfirm() {
    if (actionBusy !== null) return; // neruš uprostřed skutečného requestu
    setConfirmScheduleOpen(false);
  }

  // Skutečné volání schedule endpointu — teprve tlačítko "Ano, naplánovat
  // kampaň" uvnitř ConfirmScheduleDialog. Při selhání dialog ZŮSTÁVÁ otevřený
  // se skutečnou chybou (žádný silent retry, žádné tiché zavření).
  async function handleSchedule() {
    if (!campaign) return;
    setActionBusy("schedule");
    setActionError(null);
    try {
      const updated = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaign.id}/schedule`, { method: "POST" });
      await mutate(updated, false);
      invalidateCampaignCaches();
      setConfirmScheduleOpen(false);
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Naplánování selhalo");
    } finally {
      setActionBusy(null);
    }
  }

  async function handleCancel() {
    if (!campaign) return;
    if (!confirm(`Opravdu zrušit kampaň „${campaign.name}“?`)) return;
    setActionBusy("cancel");
    setActionError(null);
    try {
      const updated = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaign.id}/cancel`, { method: "POST" });
      await mutate(updated, false);
      invalidateCampaignCaches();
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Zrušení selhalo");
    } finally {
      setActionBusy(null);
    }
  }

  if (error) {
    return (
      <AppShell>
        <p className="text-sm text-red-600">{error.message}</p>
      </AppShell>
    );
  }
  if (!campaign) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  const persisted = campaign.persisted_status;
  const derived = campaign.derived_status;

  // UX gating podle ZNÁMÉHO backend lifecycle contractu (campaign_service.py,
  // ověřeno čtením PATCH/schedule/cancel/delete/clone service funkcí, zadání
  // bod 2) — VÝHRADNĚ pro skrytí/disable tlačítek. Skutečnou autoritu má
  // vždy backend response; 403/409 se zobrazí jako chyba, data se
  // nepředstírají jako úspěšně změněná (zadání bod 8).
  //
  // PROMO-3A6B-FIX: Campaign je plně editovatelná POUZE dokud je persisted
  // DRAFT — `apply_campaign_update` po úspěšném /schedule už PATCH pro
  // KAŽDÉ pole odmítá (409), bez ohledu na derived status (SCHEDULED i
  // derived ACTIVE jsou stejně immutable jako ENDED/CANCELLED). Dřívější
  // "PATCH dovolen i pro SCHEDULED, jen se po uložení re-validuje" byl
  // zjištěný bug (uživatel mohl tiše přepsat naplánovanou kampaň) — teď
  // frontend i backend shodně: editovatelná == DRAFT, tečka.
  const canEdit = canWrite && persisted === "DRAFT";
  const canSchedule = canWrite && persisted === "DRAFT";
  const canCancel = canWrite && persisted === "SCHEDULED" && derived !== "ENDED";
  const canDelete = canWrite && persisted === "DRAFT";
  const canClone = canWrite; // clone nemá status omezení na backendu

  return (
    <AppShell>
      <div className="mb-1 flex flex-wrap items-center gap-3">
        <h1 className="text-lg font-semibold">{campaign.name}</h1>
        <StatusBadge status={derived} />
      </div>
      <p className="mb-6 text-sm text-gray-500">
        {formatDateTime(campaign.starts_at)} – {formatDateTime(campaign.ends_at)}
      </p>

      {/* Zatímco je otevřený ConfirmScheduleDialog, chyba schedule se zobrazuje
          UVNITŘ dialogu (viz níže), ne zdvojeně tady. */}
      {actionError && !confirmScheduleOpen && <p className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{actionError}</p>}

      {!canWrite && (
        <p className="mb-6 rounded-xl border border-dashed border-gray-300 bg-gray-50 p-3 text-xs text-gray-400">
          Vaše role má ke kampaním jen čtecí přístup.
        </p>
      )}

      {/* PROMO-3A6B-FIX zadání bod 9: krátké vysvětlení, žádný nový modal/design framework. */}
      {canWrite && persisted !== "DRAFT" && (
        <p className="mb-6 rounded-xl border border-dashed border-gray-300 bg-gray-50 p-3 text-xs text-gray-400">
          {persisted === "CANCELLED" || derived === "ENDED"
            ? "Tuto kampaň již nelze upravovat. Pro změny vytvořte nový koncept (Klonovat)."
            : "Naplánovanou kampaň již nelze upravovat. Pro změny ji zrušte a vytvořte nový koncept (Klonovat)."}
        </p>
      )}

      {canWrite && !editMode && (
        <div className="mb-6 flex flex-wrap gap-2">
          {canEdit && (
            <button onClick={startEdit} className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600">
              Upravit
            </button>
          )}
          {canSchedule && (
            // PROMO-3A6C-FIX: první kliknutí NEVOLÁ schedule — jen otevře
            // ConfirmScheduleDialog, skutečný request je až jeho tlačítko.
            <button
              onClick={openScheduleConfirm}
              disabled={actionBusy !== null}
              className="rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
            >
              Naplánovat
            </button>
          )}
          {canCancel && (
            <button
              onClick={handleCancel}
              disabled={actionBusy !== null}
              className="rounded-lg border border-amber-300 px-4 py-2 text-sm font-medium text-amber-700 hover:bg-amber-50 disabled:opacity-40"
            >
              {actionBusy === "cancel" ? "…" : "Zrušit kampaň"}
            </button>
          )}
          {canClone && (
            <button
              onClick={handleClone}
              disabled={actionBusy !== null}
              className="rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
            >
              {actionBusy === "clone" ? "…" : "Klonovat"}
            </button>
          )}
          {canDelete && (
            <button
              onClick={handleDelete}
              disabled={actionBusy !== null}
              className="rounded-lg border border-red-300 px-4 py-2 text-sm font-medium text-red-600 hover:bg-red-50 disabled:opacity-40"
            >
              {actionBusy === "delete" ? "…" : "Smazat koncept"}
            </button>
          )}
        </div>
      )}

      {!editMode ? (
        <div className="grid grid-cols-2 gap-6">
          <div className="space-y-4">
            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Prodejny ({campaign.stores.length})</h2>
              {campaign.stores.length === 0 ? (
                <p className="text-xs text-gray-400">Zatím žádná prodejna (koncept lze uložit i bez ní).</p>
              ) : (
                <ul className="space-y-1 text-sm text-gray-700">
                  {campaign.stores.map((s) => (
                    <li key={s.store_id}>{s.name}</li>
                  ))}
                </ul>
              )}
            </div>

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Produkty ({campaign.items.length})</h2>
              {campaign.items.length === 0 ? (
                <p className="text-xs text-gray-400">Zatím žádný produkt.</p>
              ) : (
                <table className="w-full text-sm">
                  <thead className="text-left text-xs uppercase text-gray-400">
                    <tr>
                      <th className="py-1">Produkt</th>
                      <th className="py-1">Akční cena</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100">
                    {campaign.items.map((it) => (
                      <tr key={it.product_id}>
                        <td className="py-1.5">{it.product_name}</td>
                        <td className="py-1.5">{it.promo_price.toFixed(2)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>
          </div>

          <div className="space-y-4">
            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Vzhled</h2>
              <dl className="grid grid-cols-2 gap-y-2 text-sm">
                <dt className="text-gray-500">Šablona</dt>
                <dd>{campaign.template_name || "Automaticky (AUTO)"}</dd>
                <dt className="text-gray-500">Pozadí</dt>
                <dd>{BACKGROUND_OPTIONS.find((b) => b.value === campaign.background)?.label || campaign.background}</dd>
              </dl>
              <div className="mt-3 border-t border-gray-100 pt-3">
                <p className="mb-1 text-xs font-medium text-gray-500">Display options</p>
                {DISPLAY_OPTION_FIELDS.some((f) => campaign.display_options[f.key]) ? (
                  <ul className="text-xs text-gray-600">
                    {DISPLAY_OPTION_FIELDS.filter((f) => campaign.display_options[f.key]).map((f) => (
                      <li key={f.key}>✓ {f.label}</li>
                    ))}
                  </ul>
                ) : (
                  <p className="text-xs text-gray-400">Žádné zapnuté.</p>
                )}
              </div>
            </div>

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Metadata</h2>
              <dl className="grid grid-cols-2 gap-y-2 text-sm">
                <dt className="text-gray-500">Stav (persisted)</dt>
                <dd>{persisted}</dd>
                <dt className="text-gray-500">Vytvořeno</dt>
                <dd>{formatDateTime(campaign.created_at)}</dd>
                {campaign.scheduled_at && (
                  <>
                    <dt className="text-gray-500">Naplánováno</dt>
                    <dd>{formatDateTime(campaign.scheduled_at)}</dd>
                  </>
                )}
                {campaign.cancelled_at && (
                  <>
                    <dt className="text-gray-500">Zrušeno</dt>
                    <dd>{formatDateTime(campaign.cancelled_at)}</dd>
                  </>
                )}
                <dt className="text-gray-500">Verze</dt>
                <dd>{campaign.version}</dd>
              </dl>
            </div>
          </div>
        </div>
      ) : (
        form && (
          <div className="space-y-4">
            {saveError && <p className="rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{saveError}</p>}

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Základ</h2>
              <div className="grid grid-cols-2 gap-4">
                <div className="col-span-2">
                  <label htmlFor="campaign-edit-name" className="mb-1 block text-xs font-medium text-gray-500">Název</label>
                  <input id="campaign-edit-name"
                    value={form.name}
                    onChange={(e) => setForm((f) => (f ? { ...f, name: e.target.value } : f))}
                    className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
                  />
                </div>
                <div>
                  <label htmlFor="campaign-edit-starts-at" className="mb-1 block text-xs font-medium text-gray-500">Od</label>
                  <input id="campaign-edit-starts-at"
                    type="datetime-local"
                    value={form.starts_at}
                    onChange={(e) => setForm((f) => (f ? { ...f, starts_at: e.target.value } : f))}
                    className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
                  />
                </div>
                <div>
                  <label htmlFor="campaign-edit-ends-at" className="mb-1 block text-xs font-medium text-gray-500">Do</label>
                  <input id="campaign-edit-ends-at"
                    type="datetime-local"
                    value={form.ends_at}
                    onChange={(e) => setForm((f) => (f ? { ...f, ends_at: e.target.value } : f))}
                    className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
                  />
                </div>
              </div>
            </div>

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Prodejny</h2>
              {stores ? (
                <StoreMultiSelect
                  stores={stores}
                  selectedIds={form.stores}
                  onChange={(ids) => setForm((f) => (f ? { ...f, stores: ids } : f))}
                />
              ) : (
                <p className="text-xs text-gray-400">Načítám prodejny…</p>
              )}
            </div>

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Produkty</h2>
              <div className="mb-2 flex gap-2">
                <input
                  value={productQuery}
                  onChange={(e) => setProductQuery(e.target.value)}
                  onKeyDown={(e) => e.key === "Enter" && handleProductSearch()}
                  aria-label="Hledat produkt" placeholder="Hledat podle názvu nebo EAN…"
                  className="flex-1 rounded-lg border border-gray-300 px-3 py-2 text-sm"
                />
                <button onClick={handleProductSearch} className="rounded-lg border border-gray-300 px-4 py-2 text-sm hover:bg-gray-50">
                  Hledat
                </button>
              </div>
              {productResults.length > 0 && (
                <div className="mb-3 max-h-40 space-y-1 overflow-y-auto rounded-md border border-gray-100 p-2">
                  {productResults.map((p) => (
                    <button
                      key={p.id}
                      onClick={() => addItem(p)}
                      disabled={form.items.some((it) => it.product_id === p.id)}
                      className="block w-full rounded-md border border-gray-200 px-2 py-1.5 text-left text-xs hover:bg-gray-50 disabled:opacity-40"
                    >
                      {p.name} — {p.base_price.toFixed(2)} {p.currency} {p.ean ? `(${p.ean})` : ""}
                      {form.items.some((it) => it.product_id === p.id) ? " · již přidáno" : ""}
                    </button>
                  ))}
                </div>
              )}

              {form.items.length === 0 ? (
                <p className="text-xs text-gray-400">Zatím žádný produkt.</p>
              ) : (
                <table className="w-full text-sm">
                  <thead className="text-left text-xs uppercase text-gray-400">
                    <tr>
                      <th className="py-1">Produkt</th>
                      <th className="py-1">Akční cena</th>
                      <th className="py-1" />
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100">
                    {form.items.map((it) => (
                      <tr key={it.product_id}>
                        <td className="py-1.5">{it.product_name}</td>
                        <td className="py-1.5">
                          {/* type="text" + inputMode="decimal", NE type="number": viz PROMO
                              price input UX fix (campaignHelpers.ts) — number-input
                              controlled na parsované číslo by při každém keystroke smazal
                              rozepsané stavy jako "29.". */}
                          <input
                            type="text"
                            inputMode="decimal"
                            aria-label={`Akční cena pro ${it.product_name}`} placeholder="0.00"
                            value={it.promoPriceInput}
                            onChange={(e) => updateItemPriceInput(it.product_id, e.target.value)}
                            className="w-24 rounded-md border border-gray-300 px-2 py-1 text-sm"
                          />
                        </td>
                        <td className="py-1.5">
                          <button onClick={() => removeItem(it.product_id)} className="text-xs text-red-500 hover:underline">
                            Odebrat
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>

            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Vzhled</h2>
              <div className="grid grid-cols-2 gap-4">
                <div>
                  <label htmlFor="campaign-edit-template" className="mb-1 block text-xs font-medium text-gray-500">Šablona</label>
                  <select id="campaign-edit-template"
                    value={form.template_id}
                    onChange={(e) => setForm((f) => (f ? { ...f, template_id: e.target.value } : f))}
                    className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
                  >
                    <option value="">Automaticky (AUTO)</option>
                    {/* Explicitně jen šablony odpovídající skutečným Campaign
                        požadavkům — role PROMO, aktivní, publikovaná verze
                        (zadání bod 18). Nikdy filtr podle jména. */}
                    {templates
                      ?.filter((t) => t.role === "PROMO" && t.is_active && t.has_published_version)
                      .map((t) => (
                        <option key={t.id} value={t.id}>{t.name}</option>
                      ))}
                  </select>
                </div>
                <div>
                  <label htmlFor="campaign-edit-background" className="mb-1 block text-xs font-medium text-gray-500">Pozadí</label>
                  <select id="campaign-edit-background"
                    value={form.background}
                    onChange={(e) => setForm((f) => (f ? { ...f, background: e.target.value as CampaignBackground } : f))}
                    className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
                  >
                    {BACKGROUND_OPTIONS.map((b) => (
                      <option key={b.value} value={b.value}>{b.label}</option>
                    ))}
                  </select>
                </div>
              </div>
              <div className="mt-3 grid grid-cols-2 gap-2 border-t border-gray-100 pt-3">
                {DISPLAY_OPTION_FIELDS.map((f) => (
                  <label key={f.key} className="flex items-center gap-2 text-sm text-gray-700">
                    <input
                      type="checkbox"
                      checked={form.display_options[f.key] || false}
                      onChange={(e) =>
                        setForm((prev) =>
                          prev ? { ...prev, display_options: { ...prev.display_options, [f.key]: e.target.checked } } : prev,
                        )
                      }
                    />
                    {f.label}
                  </label>
                ))}
              </div>
            </div>

            <div className="flex gap-2">
              <button
                onClick={handleSave}
                disabled={saving}
                className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
              >
                {saving ? "Ukládám…" : "Uložit změny"}
              </button>
              <button
                onClick={cancelEdit}
                disabled={saving}
                className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50 disabled:opacity-40"
              >
                Zrušit
              </button>
            </div>
          </div>
        )
      )}

      <ConfirmScheduleDialog
        open={confirmScheduleOpen}
        name={campaign.name}
        startsAtLabel={formatDateTime(campaign.starts_at)}
        endsAtLabel={formatDateTime(campaign.ends_at)}
        storeCount={campaign.stores.length}
        productCount={campaign.items.length}
        submitting={actionBusy === "schedule"}
        error={actionError}
        onConfirm={handleSchedule}
        onCancel={closeScheduleConfirm}
      />
    </AppShell>
  );
}
