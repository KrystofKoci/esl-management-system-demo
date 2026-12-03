import { mutate } from "swr";
import { ApiError } from "@/lib/api";
import { Store } from "@/types";

// STORE-UI-2: limity 1:1 podle backend schémat (STORE-BE-1) —
// backend/app/schemas/store.py (StoreCreate/StoreUpdate) a
// backend/app/schemas/location.py (DEPARTMENT/AISLE/SHELF/POSITION *_MAX).
// Frontend validace je jen UX vrstva; backend (422) zůstává source of truth.
export const STORE_LIMITS = {
  name: 255,
  external_id: 100,
  address: 255,
  city: 120,
  region: 120,
  postal_code: 20,
} as const;

export type LocationLevel = "department" | "aisle" | "shelf" | "position";

export interface LocationLevelConfig {
  label: string; // "Oddělení"
  accusative: string; // "oddělení" — "Přidat oddělení", "Smazat oddělení"
  field: "name" | "label"; // query param pro POST + klíč v PATCH body
  maxLength: number;
  child: LocationLevel | null;
  itemPath: (id: string) => string; // PATCH/DELETE
  childrenPath: ((id: string) => string) | null; // GET/POST children
  deleteRule: string; // vysvětlení 409 dependency pro potvrzovací dialog
}

export const LOCATION_LEVELS: Record<LocationLevel, LocationLevelConfig> = {
  department: {
    label: "Oddělení",
    accusative: "oddělení",
    field: "name",
    maxLength: 255,
    child: "aisle",
    itemPath: (id) => `/api/locations/departments/${id}`,
    childrenPath: (id) => `/api/locations/departments/${id}/aisles`,
    deleteRule: "Oddělení lze smazat pouze tehdy, když neobsahuje žádnou uličku. Jinak backend smazání odmítne (409).",
  },
  aisle: {
    label: "Ulička",
    accusative: "uličku",
    field: "name",
    maxLength: 255,
    child: "shelf",
    itemPath: (id) => `/api/locations/aisles/${id}`,
    childrenPath: (id) => `/api/locations/aisles/${id}/shelves`,
    deleteRule: "Uličku lze smazat pouze tehdy, když neobsahuje žádný regál. Jinak backend smazání odmítne (409).",
  },
  shelf: {
    label: "Regál",
    accusative: "regál",
    field: "name",
    maxLength: 100,
    child: "position",
    itemPath: (id) => `/api/locations/shelves/${id}`,
    childrenPath: (id) => `/api/locations/shelves/${id}/positions`,
    deleteRule: "Regál lze smazat pouze tehdy, když neobsahuje žádnou pozici. Jinak backend smazání odmítne (409).",
  },
  position: {
    label: "Pozice",
    accusative: "pozici",
    field: "label",
    maxLength: 50,
    child: null,
    itemPath: (id) => `/api/locations/positions/${id}`,
    childrenPath: null,
    deleteRule: "Pozici lze smazat pouze tehdy, když k ní není přiřazeno žádné ESL zařízení. Jinak backend smazání odmítne (409).",
  },
};

export const storeDepartmentsPath = (storeId: string) => `/api/locations/stores/${storeId}/departments`;

/** Název/label: povinný, ne whitespace-only, max délka (po trim — backend také trimuje). */
export function validateName(raw: string, maxLength: number, fieldLabel = "Název"): string | null {
  const v = raw.trim();
  if (!v) return `${fieldLabel} nesmí být prázdný.`;
  if (v.length > maxLength) return `${fieldLabel} může mít nejvýše ${maxLength} znaků.`;
  return null;
}

function validateOptionalLength(raw: string, maxLength: number, fieldLabel: string): string | null {
  return raw.trim().length > maxLength ? `${fieldLabel} může mít nejvýše ${maxLength} znaků.` : null;
}

/**
 * GPS input -> number | null. Prázdný vstup = null (explicitní vymazání).
 * Akceptuje desetinnou čárku i tečku.
 */
export function parseGps(raw: string, kind: "lat" | "lng"): { value: number | null; error: string | null } {
  const v = raw.trim();
  if (!v) return { value: null, error: null };
  const n = Number(v.replace(",", "."));
  const label = kind === "lat" ? "GPS šířka (lat)" : "GPS délka (lng)";
  if (!Number.isFinite(n)) return { value: null, error: `${label} musí být číslo.` };
  const limit = kind === "lat" ? 90 : 180;
  if (n < -limit || n > limit) return { value: null, error: `${label} musí být v rozsahu -${limit} až ${limit}.` };
  return { value: n, error: null };
}

export interface StoreFormValues {
  name: string;
  external_id: string;
  address: string;
  city: string;
  region: string;
  postal_code: string;
  gps_lat: string;
  gps_lng: string;
  is_active: boolean;
}

export const EMPTY_STORE_FORM: StoreFormValues = {
  name: "", external_id: "", address: "", city: "", region: "", postal_code: "", gps_lat: "", gps_lng: "", is_active: true,
};

export function storeToForm(s: Store): StoreFormValues {
  return {
    name: s.name,
    external_id: s.external_id ?? "",
    address: s.address,
    city: s.city,
    region: s.region ?? "",
    postal_code: s.postal_code,
    gps_lat: s.gps_lat === null ? "" : String(s.gps_lat),
    gps_lng: s.gps_lng === null ? "" : String(s.gps_lng),
    is_active: s.is_active,
  };
}

export interface StorePayload {
  name: string;
  external_id: string | null;
  address: string;
  city: string;
  region: string | null;
  postal_code: string;
  gps_lat: number | null;
  gps_lng: number | null;
  is_active: boolean;
}

/**
 * Validuje formulář a převede ho na payload ve tvaru StoreCreate/StoreUpdate.
 * Nullable sloupce (external_id, region, gps_lat, gps_lng) se při prázdném vstupu
 * posílají jako explicitní `null`; NOT NULL textové sloupce (address, city,
 * postal_code) jako "" — backend na ně `null` odmítá 422.
 */
export function formToPayload(f: StoreFormValues): { payload: StorePayload | null; errors: string[] } {
  const errors: string[] = [];
  const nameErr = validateName(f.name, STORE_LIMITS.name, "Název prodejny");
  if (nameErr) errors.push(nameErr);
  for (const [key, label] of [
    ["external_id", "Externí ID"], ["address", "Adresa"], ["city", "Město"], ["region", "Region"], ["postal_code", "PSČ"],
  ] as const) {
    const err = validateOptionalLength(f[key], STORE_LIMITS[key], label);
    if (err) errors.push(err);
  }
  const lat = parseGps(f.gps_lat, "lat");
  const lng = parseGps(f.gps_lng, "lng");
  if (lat.error) errors.push(lat.error);
  if (lng.error) errors.push(lng.error);
  if (errors.length > 0) return { payload: null, errors };

  const externalId = f.external_id.trim();
  const region = f.region.trim();
  return {
    payload: {
      name: f.name.trim(),
      external_id: externalId ? externalId : null,
      address: f.address.trim(),
      city: f.city.trim(),
      region: region ? region : null,
      postal_code: f.postal_code.trim(),
      gps_lat: lat.value,
      gps_lng: lng.value,
      is_active: f.is_active,
    },
    errors,
  };
}

/** PATCH diff: jen pole, která se oproti backend stavu skutečně změnila (včetně změny na null). */
export function diffStorePayload(original: Store, next: StorePayload): Partial<StorePayload> {
  const diff: Partial<StorePayload> = {};
  (Object.keys(next) as (keyof StorePayload)[]).forEach((key) => {
    // Chybějící hodnota na backendu (starší odpověď bez pole) = null, ne změna.
    if (next[key] !== (original[key] ?? null)) (diff as Record<string, unknown>)[key] = next[key];
  });
  return diff;
}

/**
 * Čitelná chybová hláška z ApiError. Text `detail` už formátuje sdílený
 * `formatApiErrorDetail` v apiFetch (string i Pydantic 422 pole) — tady se
 * jen doplní kontext podle HTTP statusu, žádný paralelní parser detailu.
 */
export function describeApiError(err: unknown, fallback: string): string {
  if (err instanceof ApiError) {
    switch (err.status) {
      case 403:
        return `Nemáte oprávnění k této akci. (${err.message})`;
      case 404:
        return `Objekt nebyl nalezen — mohl být mezitím smazán. (${err.message})`;
      case 409:
        return err.message;
      case 422:
        return `Neplatná data: ${err.message}`;
      default:
        return err.message;
    }
  }
  return err instanceof Error ? err.message : fallback;
}

/** Revalidace Store klíčů po mutation — seznam i detail (backend truth, žádný optimistic update). */
export function invalidateStoreCaches(storeId?: string) {
  mutate("/api/stores");
  if (storeId) mutate(`/api/stores/${storeId}`);
}
