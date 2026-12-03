import { mutate as globalMutate } from "swr";

// datetime-local input očekává "YYYY-MM-DDTHH:mm" v LOKÁLNÍM čase (bez
// timezone) — Date gettery (getFullYear/getHours/...) vrací lokální čas
// prohlížeče, na rozdíl od toISOString() (ten by dal UTC). PROMO-3A6B
// zadání bod 16: ověřeno manuálně (viz PROMO-3A6B report bod J) round-trip
// lokální input -> new Date(value) (prohlížeč parsuje BEZ 'Z'/offsetu jako
// lokální čas) -> .toISOString() -> UTC instant, který backend
// (CampaignUpdate._reject_naive_datetime / CampaignCreate) přijme jako
// timezone-aware. PROMO-3A6C: extrahováno ze `campaigns/[id]/page.tsx`, aby
// wizard (`campaigns/new/page.tsx`) používal STEJNÝ ověřený pattern, ne
// druhou kopii (zadání bod 5 "Použij již ověřený timezone pattern z
// Campaign detail editace").
export function isoToLocalInputValue(iso: string): string {
  const d = new Date(iso);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function localInputValueToIso(value: string): string {
  return new Date(value).toISOString();
}

export function formatDateTime(iso: string): string {
  try {
    return new Date(iso).toLocaleString("cs-CZ");
  } catch {
    return iso;
  }
}

// Stejný pattern jako AppShell.tsx::handleLogout (swrMutate s filtr funkcí) —
// invaliduje list i detail SWR klíče napříč libovolnými filtry, aby se
// mutace (create/PATCH/schedule/cancel/clone/delete) projeví na `/campaigns`
// po návratu beze zbytečného F5.
export function invalidateCampaignCaches() {
  globalMutate((key) => typeof key === "string" && key.startsWith("/api/promotions/campaigns"));
}

// PROMO price input UX fix (Campaign new-wizard + DRAFT edit form): promo_price
// form state se během editace drží jako STRING, ne number — `Number(value)`
// na každý keystroke (a zpětné dosazení výsledku do controlled inputu) by
// tiše mazal rozepsané mezistavy jako "29." (trailing tečka) nebo ""
// (prázdné pole by se okamžitě změnilo na "0"). Sdíleno mezi
// `campaigns/new/page.tsx` a `campaigns/[id]/page.tsx`, aby existovala JEDNA
// definice "co je rozepsané platné číslo", ne dvě kopie.
export const PARTIAL_DECIMAL_RE = /^\d*\.?\d*$/;

// Přijímá RAW string z inputu; vrací `null` pro rozepsané/neúplné stavy
// ("", ".") i pro cokoliv nedosažitelně neplatné — teprve toto je moment,
// kdy se z uživatelova textu stává skutečné číslo (pro payload/validaci).
export function parsePromoPriceInput(raw: string): number | null {
  const trimmed = raw.trim();
  if (trimmed === "" || trimmed === ".") return null;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : null;
}
