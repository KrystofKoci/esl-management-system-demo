"use client";

import { useRouter } from "next/navigation";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import ConfirmScheduleDialog from "@/components/ConfirmScheduleDialog";
import StoreMultiSelect from "@/components/StoreMultiSelect";
import { apiFetch, ApiError } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { canWriteCampaigns } from "@/lib/campaignAccess";
import { invalidateCampaignCaches, localInputValueToIso, PARTIAL_DECIMAL_RE, parsePromoPriceInput } from "@/lib/campaignHelpers";
import { CampaignBackground, CampaignDetail, CampaignPreview } from "@/types/campaign";
import { Product, Store } from "@/types";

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

// PROMO-3A6B zadání bod 17 (znovu platné pro wizard, zadání PROMO-3A6C bod 8):
// display_options je volný dict, tyto 4 klíče jsou zatím jediné se známým
// významem. "show_original_price=false může nechat statický label 'dříve'"
// je KNOWN DEBT v rendereru — neopravuje se zde.
const DISPLAY_OPTION_FIELDS: { key: string; label: string }[] = [
  { key: "show_original_price", label: "Zobrazit původní cenu" },
  { key: "show_discount", label: "Zobrazit slevu" },
  { key: "show_ean", label: "Zobrazit EAN" },
  { key: "show_validity", label: "Zobrazit platnost" },
];

type Step = 1 | 2 | 3 | 4 | 5 | 6;

const STEP_LABELS: Record<Step, string> = {
  1: "Základ",
  2: "Prodejny",
  3: "Produkty a ceny",
  4: "Vzhled",
  5: "Náhled",
  6: "Potvrzení",
};

interface WizardItem {
  product_id: string;
  product_name: string;
  ean: string | null;
  base_price: number;
  currency: string;
  // PROMO price input UX fix: drženo jako STRING po celou dobu editace, ne
  // number — jinak `Number(value)` na každý keystroke (a zpětné dosazení do
  // controlled inputu) tiše maže rozepsané mezistavy jako "29." (trailing
  // tečka) nebo "" (prázdné pole se okamžitě mění na "0"). Parsování na
  // číslo se děje AŽ v `parsedPromoPrice`/`buildPayload`/finální validaci.
  promoPriceInput: string;
}

// UX validation (zadání bod 7) — backend (create/PATCH `assert_positive_promo_prices`,
// schedule `validate_campaign_schedulable`) zůstává authoritative, tohle je
// jen předběžná zpětná vazba. Prázdné pole / osamocená tečka ("", ".") se
// NEHLÁSÍ jako chyba — to je legitimní rozepsaný stav, ne neplatná hodnota
// (dodatečné zadání: "netrestej uživatele za přechodný syntaktický stav").
function itemPriceError(item: WizardItem): string | null {
  const n = parsePromoPriceInput(item.promoPriceInput);
  if (n === null) return null;
  if (n <= 0) return "Akční cena musí být kladné číslo.";
  if (n >= item.base_price) return `Akční cena musí být nižší než základní cena (${item.base_price.toFixed(2)}).`;
  return null;
}

// Finální/striktní validace (dodatečné zadání: "Finální validace při Další /
// Náhled musí být striktní") — rozepsané ("", ".") i syntakticky nedokončené
// hodnoty se zde NEODPOUŠTÍ, na rozdíl od `itemPriceError` použitého jen pro
// live zpětnou vazbu za psaní.
function allItemPricesValid(items: WizardItem[]): boolean {
  return items.every((it) => {
    const n = parsePromoPriceInput(it.promoPriceInput);
    return n !== null && n > 0 && n < it.base_price;
  });
}

export default function NewCampaignWizard() {
  const router = useRouter();
  const { role, isLoading: meLoading } = useCurrentUser();
  const canWrite = canWriteCampaigns(role);

  const [step, setStep] = useState<Step>(1);

  // --- wizard client-side state (zadání bod 4: React state, žádný nový framework) ---
  const [name, setName] = useState("");
  const [startsAt, setStartsAt] = useState("");
  const [endsAt, setEndsAt] = useState("");
  const [storeIds, setStoreIds] = useState<string[]>([]);
  const [items, setItems] = useState<WizardItem[]>([]);
  const [templateId, setTemplateId] = useState("");
  // zadání bod 8: default YELLOW.
  const [background, setBackground] = useState<CampaignBackground>("YELLOW");
  const [displayOptions, setDisplayOptions] = useState<Record<string, boolean>>({
    show_original_price: false, show_discount: false, show_ean: false, show_validity: false,
  });

  // --- persistence (zadání bod 9-10): DRAFT vzniká AŽ při přechodu na Preview
  // (krok 4 -> 5), stejné ID/version se dál PATCHuje při každém dalším vstupu
  // do Preview (Back -> změna -> Next znovu) — nikdy druhá Campaign za jednu
  // wizard session. ---
  const [campaignId, setCampaignId] = useState<string | null>(null);
  const [version, setVersion] = useState<number | null>(null);
  const [preview, setPreview] = useState<CampaignPreview | null>(null);

  const [productQuery, setProductQuery] = useState("");
  const [productResults, setProductResults] = useState<Product[]>([]);
  const [basicsError, setBasicsError] = useState<string | null>(null);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const [scheduleError, setScheduleError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  // PROMO-3A6C-FIX: první kliknutí na "Naplánovat" jen OTEVŘE potvrzovací
  // dialog — skutečný schedule request odešle až jeho vlastní tlačítko.
  const [confirmScheduleOpen, setConfirmScheduleOpen] = useState(false);

  // GET /api/stores je už RBAC-scoped — STORE_MANAGER vidí jen své prodejny
  // (zadání bod 6, 20: žádná vlastní client-side store scope logika, žádné
  // čtení scope z JWT).
  const { data: stores } = useSWR("/api/stores", storesFetcher, { shouldRetryOnError: false });
  const { data: templates } = useSWR("/api/esl/templates/list", templatesFetcher, { shouldRetryOnError: false });

  if (meLoading) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }
  if (!canWrite) {
    // Backend (require_permission(PROMOTION_WRITE)) by request stejně zamítl
    // 403 — tohle je jen srozumitelná zpráva místo formuláře, který by stejně
    // nešel odeslat (zadání bod 3, 19).
    return (
      <AppShell>
        <p className="text-sm text-gray-500">Vaše role nemá oprávnění vytvářet kampaně.</p>
      </AppShell>
    );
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
    // zadání bod 7: duplicitní produkt nesmí být přidán dvakrát.
    // promoPriceInput start "" (prázdné), NIKDY "0" — prázdné pole je validní
    // rozepsaný stav, "0" by vypadalo jako už zadaná (neplatná) hodnota.
    setItems((prev) => {
      if (prev.some((it) => it.product_id === p.id)) return prev;
      return [...prev, { product_id: p.id, product_name: p.name, ean: p.ean, base_price: p.base_price, currency: p.currency, promoPriceInput: "" }];
    });
  }

  function removeItem(productId: string) {
    setItems((prev) => prev.filter((it) => it.product_id !== productId));
  }

  function updateItemPriceInput(productId: string, value: string) {
    // Odmítne znak, který by nikdy nemohl být součástí čísla (např. druhá
    // tečka, písmeno) — jinak ulož RAW string beze změny, žádné
    // Number()/zaokrouhlení při každém keystroke.
    if (value !== "" && !PARTIAL_DECIMAL_RE.test(value)) return;
    setItems((prev) => prev.map((it) => (it.product_id === productId ? { ...it, promoPriceInput: value } : it)));
  }

  function validateBasics(): string | null {
    if (!name.trim()) return "Název kampaně je povinný.";
    if (!startsAt || !endsAt) return "Vyplňte začátek i konec kampaně.";
    if (new Date(startsAt).getTime() >= new Date(endsAt).getTime()) return "Datum konce musí být po datu začátku.";
    return null;
  }

  function goNextFromBasics() {
    const err = validateBasics();
    setBasicsError(err);
    if (err) return;
    setStep(2);
  }

  function buildPayload() {
    return {
      name: name.trim(),
      starts_at: localInputValueToIso(startsAt),
      ends_at: localInputValueToIso(endsAt),
      background,
      template_id: templateId || null,
      display_options: displayOptions,
      stores: storeIds,
      // parsePromoPriceInput tady vrátí non-null pro každou položku — vstup
      // do syncDraftAndPreview je gatovaný `allItemPricesValid` na kroku 3/4.
      items: items.map((it) => ({ product_id: it.product_id, promo_price: parsePromoPriceInput(it.promoPriceInput) ?? 0 })),
    };
  }

  // PROMO-3A6C zadání bod 9-10: JEDNA Campaign za wizard session. Poprvé
  // POST create; každý DALŠÍ vstup do Preview (Back -> změna -> Next znovu)
  // PATCHuje STEJNÉ `campaignId` s `expected_version` — nikdy druhý POST
  // create. `submitting` brání double-clicku (zadání bod 18).
  async function syncDraftAndPreview() {
    if (submitting) return;
    setPreviewError(null);
    setSubmitting(true);
    try {
      const payload = buildPayload();
      let detail: CampaignDetail;
      if (campaignId === null) {
        detail = await apiFetch<CampaignDetail>("/api/promotions/campaigns", {
          method: "POST", body: JSON.stringify(payload),
        });
      } else {
        detail = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaignId}`, {
          method: "PATCH", body: JSON.stringify({ ...payload, expected_version: version }),
        });
      }
      setCampaignId(detail.id);
      setVersion(detail.version);
      invalidateCampaignCaches();

      const previewData = await apiFetch<CampaignPreview>(`/api/promotions/campaigns/${detail.id}/preview`, { method: "POST" });
      setPreview(previewData);
      setStep(5);
    } catch (err) {
      if (err instanceof ApiError && err.status === 409 && campaignId) {
        // zadání bod 16: nikdy nepřepisuj server data naslepo, žádný silent
        // retry — načti aktuální verzi, ať se další pokus opírá o pravdivá data.
        setPreviewError(`${err.message} Zkuste to znovu.`);
        try {
          const fresh = await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaignId}`);
          setVersion(fresh.version);
        } catch {
          // sekundární selhání načtení — chyba výše je dost informativní
        }
      } else {
        setPreviewError(err instanceof Error ? err.message : "Uložení konceptu selhalo");
      }
    } finally {
      setSubmitting(false);
    }
  }

  function handleCancelWizard() {
    // zadání bod 17: pokud DRAFT už existuje, NEMAŽE se — je to legitimní
    // pracovní stav (zadání bod 11), uživatel ho najde v Campaign listu.
    router.push("/campaigns");
  }

  function handleSaveDraft() {
    if (!campaignId) return;
    // Data jsou už persistovaná (poslední sync proběhl při vstupu do Preview) —
    // "Uložit jako koncept" tedy nepotřebuje žádné další API volání.
    invalidateCampaignCaches();
    router.push(`/campaigns/${campaignId}`);
  }

  // PROMO-3A6C-FIX: první kliknutí na "Naplánovat" v kroku 6 volá TOTO — jen
  // otevře potvrzovací dialog, žádný API request.
  function openScheduleConfirm() {
    setScheduleError(null);
    setConfirmScheduleOpen(true);
  }

  function closeScheduleConfirm() {
    if (submitting) return; // neruš uprostřed skutečného requestu
    setConfirmScheduleOpen(false);
  }

  // Skutečné volání schedule endpointu — teprve tlačítko "Ano, naplánovat
  // kampaň" uvnitř ConfirmScheduleDialog. Při selhání dialog ZŮSTÁVÁ otevřený
  // se skutečnou chybou (žádný silent retry, žádné tiché zavření).
  async function handleScheduleAndFinish() {
    if (!campaignId || submitting) return;
    setScheduleError(null);
    setSubmitting(true);
    try {
      await apiFetch<CampaignDetail>(`/api/promotions/campaigns/${campaignId}/schedule`, { method: "POST" });
      invalidateCampaignCaches();
      setConfirmScheduleOpen(false);
      router.push(`/campaigns/${campaignId}`);
    } catch (err) {
      // zadání bod 15: DRAFT zůstává, chyba je čitelná (formatApiErrorDetail
      // umí {message, errors[]} tvar), uživatel se může vrátit a opravit.
      setScheduleError(err instanceof Error ? err.message : "Naplánování selhalo");
    } finally {
      setSubmitting(false);
    }
  }

  const validPromoTemplates = (templates || []).filter((t) => t.role === "PROMO" && t.is_active && t.has_published_version);
  const selectedTemplateName = templateId ? templates?.find((t) => t.id === templateId)?.name : null;
  const backgroundLabel = BACKGROUND_OPTIONS.find((b) => b.value === background)?.label || background;

  return (
    <AppShell>
      <h1 className="mb-1 text-lg font-semibold">Nová kampaň</h1>
      <p className="mb-6 text-xs font-medium uppercase tracking-wide text-gray-400">
        Krok {step} z 6: {STEP_LABELS[step]}
      </p>

      {step === 1 && (
        <div className="max-w-lg space-y-4 rounded-xl border border-gray-200 bg-white p-5">
          {basicsError && <p className="rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{basicsError}</p>}
          <div>
            <label htmlFor="campaign-name" className="mb-1 block text-xs font-medium text-gray-500">Název kampaně</label>
            <input id="campaign-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <div>
            <label htmlFor="campaign-starts-at" className="mb-1 block text-xs font-medium text-gray-500">Začátek</label>
            <input id="campaign-starts-at"
              type="datetime-local"
              value={startsAt}
              onChange={(e) => setStartsAt(e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <div>
            <label htmlFor="campaign-ends-at" className="mb-1 block text-xs font-medium text-gray-500">Konec</label>
            <input id="campaign-ends-at"
              type="datetime-local"
              value={endsAt}
              onChange={(e) => setEndsAt(e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <div className="flex gap-2">
            <button onClick={handleCancelWizard} className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50">
              Zrušit tvorbu
            </button>
            <button onClick={goNextFromBasics} className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600">
              Další
            </button>
          </div>
        </div>
      )}

      {step === 2 && (
        <div className="max-w-lg space-y-4 rounded-xl border border-gray-200 bg-white p-5">
          <p className="text-xs text-gray-500">
            Vyberte alespoň jednu prodejnu. Seznam odpovídá vašemu přístupu (GET /api/stores).
          </p>
          {stores ? (
            <StoreMultiSelect stores={stores} selectedIds={storeIds} onChange={setStoreIds} />
          ) : (
            <p className="text-xs text-gray-400">Načítám prodejny…</p>
          )}
          <div className="flex gap-2">
            <button onClick={() => setStep(1)} className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50">
              Zpět
            </button>
            <button
              onClick={() => setStep(3)}
              disabled={storeIds.length === 0}
              className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              Další
            </button>
          </div>
          {storeIds.length === 0 && (
            <p className="text-xs text-gray-400">Pro pokračování je potřeba vybrat alespoň jednu prodejnu.</p>
          )}
        </div>
      )}

      {step === 3 && (
        <div className="max-w-2xl space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-5">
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
              <div className="max-h-40 space-y-1 overflow-y-auto rounded-md border border-gray-100 p-2">
                {productResults.map((p) => {
                  const already = items.some((it) => it.product_id === p.id);
                  return (
                    <button
                      key={p.id}
                      onClick={() => addItem(p)}
                      disabled={already}
                      className="block w-full rounded-md border border-gray-200 px-2 py-1.5 text-left text-xs hover:bg-gray-50 disabled:opacity-40"
                    >
                      {p.name} — {p.base_price.toFixed(2)} {p.currency} {p.ean ? `(${p.ean})` : p.sku ? `(${p.sku})` : ""}
                      {already ? " · již přidáno" : ""}
                    </button>
                  );
                })}
              </div>
            )}
          </div>

          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Vybrané produkty ({items.length})</h2>
            {items.length === 0 ? (
              <p className="text-xs text-gray-400">Zatím žádný produkt.</p>
            ) : (
              <table className="w-full text-sm">
                <thead className="text-left text-xs uppercase text-gray-400">
                  <tr>
                    <th className="py-1">Produkt</th>
                    <th className="py-1">Základní cena</th>
                    <th className="py-1">Akční cena</th>
                    <th className="py-1" />
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100">
                  {items.map((it) => {
                    const err = itemPriceError(it);
                    return (
                      <tr key={it.product_id}>
                        <td className="py-1.5">
                          {it.product_name}
                          {it.ean ? ` (${it.ean})` : ""}
                        </td>
                        <td className="py-1.5">{it.base_price.toFixed(2)} {it.currency}</td>
                        <td className="py-1.5">
                          {/* type="text" + inputMode="decimal", NE type="number": number-input
                              controlled na parsované číslo by při každém keystroke smazal
                              rozepsané stavy jako "29." (viz PROMO price input UX fix). */}
                          <input
                            type="text"
                            inputMode="decimal"
                            aria-label={`Akční cena pro ${it.product_name}`} placeholder="0.00"
                            value={it.promoPriceInput}
                            onChange={(e) => updateItemPriceInput(it.product_id, e.target.value)}
                            className={`w-24 rounded-md border px-2 py-1 text-sm ${err ? "border-red-400" : "border-gray-300"}`}
                          />
                          {err && <p className="mt-0.5 text-xs text-red-600">{err}</p>}
                        </td>
                        <td className="py-1.5">
                          <button onClick={() => removeItem(it.product_id)} className="text-xs text-red-500 hover:underline">
                            Odebrat
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            )}
          </div>

          <div className="flex gap-2">
            <button onClick={() => setStep(2)} className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50">
              Zpět
            </button>
            {/* Dodatečné zadání: "Finální validace při Další / Náhled musí být
                striktní" — na rozdíl od `itemPriceError` (live feedback,
                odpouští rozepsané "", ".") tady se PŘED pokračováním vyžaduje
                u KAŽDÉ položky plně platná, dokončená cena. 0 produktů smí
                pokračovat beze změny (prázdný seznam validuje backend/preview). */}
            <button
              onClick={() => setStep(4)}
              disabled={items.length > 0 && !allItemPricesValid(items)}
              className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              Další
            </button>
          </div>
          {items.length > 0 && !allItemPricesValid(items) && (
            <p className="text-xs text-gray-400">Doplňte platnou akční cenu u všech produktů.</p>
          )}
        </div>
      )}

      {step === 4 && (
        <div className="max-w-lg space-y-4 rounded-xl border border-gray-200 bg-white p-5">
          <div>
            <label htmlFor="campaign-template" className="mb-1 block text-xs font-medium text-gray-500">Šablona</label>
            <select id="campaign-template"
              value={templateId}
              onChange={(e) => setTemplateId(e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            >
              <option value="">Automaticky (AUTO)</option>
              {/* Explicitně jen šablony odpovídající skutečným Campaign
                  požadavkům — role PROMO, aktivní, publikovaná verze (zadání
                  bod 8). Nikdy filtr podle jména. */}
              {validPromoTemplates.map((t) => (
                <option key={t.id} value={t.id}>{t.name}</option>
              ))}
            </select>
          </div>
          <div>
            <label htmlFor="campaign-background" className="mb-1 block text-xs font-medium text-gray-500">Pozadí</label>
            <select id="campaign-background"
              value={background}
              onChange={(e) => setBackground(e.target.value as CampaignBackground)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            >
              {BACKGROUND_OPTIONS.map((b) => (
                <option key={b.value} value={b.value}>{b.label}</option>
              ))}
            </select>
          </div>
          <div className="grid grid-cols-2 gap-2 border-t border-gray-100 pt-3">
            {DISPLAY_OPTION_FIELDS.map((f) => (
              <label key={f.key} className="flex items-center gap-2 text-sm text-gray-700">
                <input
                  type="checkbox"
                  checked={displayOptions[f.key] || false}
                  onChange={(e) => setDisplayOptions((prev) => ({ ...prev, [f.key]: e.target.checked }))}
                />
                {f.label}
              </label>
            ))}
          </div>
          {previewError && <p className="rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{previewError}</p>}
          <div className="flex gap-2">
            <button
              onClick={() => setStep(3)}
              disabled={submitting}
              className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50 disabled:opacity-40"
            >
              Zpět
            </button>
            <button
              onClick={syncDraftAndPreview}
              disabled={submitting || (items.length > 0 && !allItemPricesValid(items))}
              className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              {submitting ? "Ukládám…" : "Náhled"}
            </button>
          </div>
        </div>
      )}

      {step === 5 && preview && (
        <div className="max-w-2xl space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Dopad kampaně</h2>
            <dl className="grid grid-cols-2 gap-y-2 text-sm">
              <dt className="text-gray-500">Prodejny</dt>
              <dd>{preview.affected_stores_count}</dd>
              <dt className="text-gray-500">Produkty</dt>
              <dd>{preview.affected_products_count}</dd>
              <dt className="text-gray-500">Ovlivněné ESL</dt>
              <dd>{preview.affected_devices_count}</dd>
              <dt className="text-gray-500">Podporují požadované pozadí</dt>
              <dd>{preview.devices_supporting_background}</dd>
              <dt className="text-gray-500">Použijí náhradní pozadí</dt>
              <dd>{preview.devices_needing_background_fallback}</dd>
              <dt className="text-gray-500">Šablona</dt>
              <dd>
                {preview.template_selected.mode === "AUTO" ? "Automaticky" : "Explicitní"} —{" "}
                {preview.template_selected.template_name || "—"}
                {!preview.template_selected.valid ? " (neplatná)" : ""}
              </dd>
            </dl>
            {preview.devices_needing_background_fallback > 0 && (
              <p className="mt-3 rounded-md bg-amber-50 px-3 py-2 text-xs text-amber-700">
                {preview.devices_needing_background_fallback} cenovek nepodporuje zvolené pozadí a použije bezpečnou
                náhradní variantu. To není důvod kampaň blokovat.
              </p>
            )}
          </div>

          {preview.validation_warnings.length > 0 && (
            <div className="rounded-xl border border-amber-200 bg-amber-50 p-4">
              <h2 className="mb-2 text-sm font-semibold text-amber-800">Upozornění</h2>
              <ul className="list-inside list-disc text-xs text-amber-700">
                {preview.validation_warnings.map((w, i) => (
                  <li key={i}>{w}</li>
                ))}
              </ul>
            </div>
          )}

          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Ukázkové ceny</h2>
            {preview.sample_prices.length === 0 ? (
              <p className="text-xs text-gray-400">Žádné produkty.</p>
            ) : (
              <table className="w-full text-sm">
                <thead className="text-left text-xs uppercase text-gray-400">
                  <tr>
                    <th className="py-1">Produkt</th>
                    <th className="py-1">Základní</th>
                    <th className="py-1">Akční</th>
                    <th className="py-1">Sleva</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100">
                  {preview.sample_prices.map((sp) => (
                    <tr key={sp.product_id}>
                      <td className="py-1.5">{sp.product_name}</td>
                      <td className="py-1.5">{sp.base_price.toFixed(2)}</td>
                      <td className="py-1.5">{sp.promo_price.toFixed(2)}</td>
                      <td className="py-1.5">{sp.discount_percent != null ? `${sp.discount_percent.toFixed(1)} %` : "—"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>

          <div className="flex gap-2">
            <button onClick={() => setStep(4)} className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50">
              Zpět
            </button>
            <button onClick={() => setStep(6)} className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600">
              Další
            </button>
          </div>
        </div>
      )}

      {step === 6 && (
        <div className="max-w-2xl space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Shrnutí</h2>
            <dl className="grid grid-cols-2 gap-y-2 text-sm">
              <dt className="text-gray-500">Název</dt>
              <dd>{name}</dd>
              <dt className="text-gray-500">Od</dt>
              <dd>{startsAt.replace("T", " ")}</dd>
              <dt className="text-gray-500">Do</dt>
              <dd>{endsAt.replace("T", " ")}</dd>
              <dt className="text-gray-500">Prodejny</dt>
              <dd>{stores?.filter((s) => storeIds.includes(s.id)).map((s) => s.name).join(", ") || "—"}</dd>
              <dt className="text-gray-500">Produkty</dt>
              <dd>{items.length}</dd>
              <dt className="text-gray-500">Šablona</dt>
              <dd>{selectedTemplateName || "Automaticky"}</dd>
              <dt className="text-gray-500">Pozadí</dt>
              <dd>{backgroundLabel}</dd>
            </dl>
          </div>

          <div className="flex flex-wrap gap-2">
            <button
              onClick={() => setStep(5)}
              disabled={submitting}
              className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50 disabled:opacity-40"
            >
              Zpět
            </button>
            <button
              onClick={handleSaveDraft}
              disabled={submitting}
              className="rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
            >
              Uložit jako koncept
            </button>
            {/* PROMO-3A6C-FIX: první kliknutí NEVOLÁ schedule — jen otevře
                ConfirmScheduleDialog, skutečný request je až jeho tlačítko. */}
            <button
              onClick={openScheduleConfirm}
              disabled={submitting}
              className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              Naplánovat
            </button>
          </div>
        </div>
      )}

      <ConfirmScheduleDialog
        open={confirmScheduleOpen}
        name={name}
        startsAtLabel={startsAt.replace("T", " ")}
        endsAtLabel={endsAt.replace("T", " ")}
        storeCount={storeIds.length}
        productCount={items.length}
        submitting={submitting}
        error={scheduleError}
        onConfirm={handleScheduleAndFinish}
        onCancel={closeScheduleConfirm}
      />
    </AppShell>
  );
}
