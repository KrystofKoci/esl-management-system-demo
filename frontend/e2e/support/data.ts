/**
 * E2E-2: deterministická seed data — zrcadlí backend/app/e2e/seed.py (jediný zdroj pravdy).
 * Hesla sem nepatří (E2E_USER_PASSWORD z prostředí runneru).
 */
export type Role =
  | "a-admin"
  | "a-super"
  | "a1-manager"
  | "a2-manager"
  | "a1-operator"
  | "a1-readonly"
  | "b-admin"
  | "a1-pwchange"
  | "a1-pwreset"
  | "a-area"
  | "a-nostore"
  | "a1-mfa"
  | "a1-forget";

export const USERS: Record<Role, { tenant: string; email: string; role: string }> = {
  "a-admin": { tenant: "e2e-a", email: "a-admin@e2e.example.com", role: "TENANT_ADMIN" },
  "a-super": { tenant: "e2e-a", email: "a-super@e2e.example.com", role: "SUPER_ADMIN" },
  "a1-manager": { tenant: "e2e-a", email: "a1-manager@e2e.example.com", role: "STORE_MANAGER" },
  "a2-manager": { tenant: "e2e-a", email: "a2-manager@e2e.example.com", role: "STORE_MANAGER" },
  "a1-operator": { tenant: "e2e-a", email: "a1-operator@e2e.example.com", role: "STORE_OPERATOR" },
  "a1-readonly": { tenant: "e2e-a", email: "a1-readonly@e2e.example.com", role: "READ_ONLY" },
  "b-admin": { tenant: "e2e-b", email: "b-admin@e2e.example.com", role: "TENANT_ADMIN" },
  // SEC-PROD-3: vyhrazení uživatelé pro password P0 (jejich heslo se v testu mění).
  "a1-pwchange": { tenant: "e2e-a", email: "a1-pwchange@e2e.example.com", role: "READ_ONLY" },
  "a1-pwreset": { tenant: "e2e-a", email: "a1-pwreset@e2e.example.com", role: "READ_ONLY" },
  // 8A-2B-9B: oblastní vedoucí (A1 + A2 -> pohled oblasti) a uživatel bez prodejny (prázdný stav).
  "a-area": { tenant: "e2e-a", email: "a-area@e2e.example.com", role: "STORE_MANAGER" },
  "a-nostore": { tenant: "e2e-a", email: "a-nostore@e2e.example.com", role: "STORE_OPERATOR" },
  // 8A-2B-12B: vyhrazení uživatelé — správa vlastního MFA; zapomenutí a export osobních údajů.
  "a1-mfa": { tenant: "e2e-a", email: "a1-mfa@e2e.example.com", role: "READ_ONLY" },
  "a1-forget": { tenant: "e2e-a", email: "a1-forget@e2e.example.com", role: "READ_ONLY" },
};

export const ROLES = Object.keys(USERS) as Role[];

// 8A-2B-12A: správce, kterému seed MFA záměrně NEzapsal — E2E na něm prochází první zápis (není v ROLES: nemá
// storageState, dokud zápisem neprojde).
export const MFA_ENROLL_USER = { tenant: "e2e-a", email: "a-mfa-new@e2e.example.com" } as const;

export const STORES = {
  A1: "E2E Prodejna A1",
  A2: "E2E Prodejna A2",
  B1: "E2E Prodejna B1",
} as const;

export const PRODUCTS = {
  ESL: { name: "E2E Registrace produkt", price: 19.9, ean: "8590000000163" },
  PRICE: { name: "E2E Chléb kmínový", price: 39.9, ean: "8590000000101" },
  TPL: { name: "E2E Máslo 250 g", price: 54.9, ean: "8590000000118" },
  CAMP: { name: "E2E Káva mletá 250 g", price: 129.9, ean: "8590000000125" },
  NOTIF: { name: "E2E Jogurt bílý", price: 14.9, ean: "8590000000132" },
  RBAC1: { name: "E2E Mléko 1 l", price: 24.9, ean: "8590000000149" },
  RBAC2: { name: "E2E Rohlík", price: 3.9, ean: "8590000000156" },
  OPER: { name: "E2E Voda 1,5 l", price: 12.9, ean: "8590000000170" },
  B: { name: "E2E B Sýr eidam", price: 79.9, ean: "8590000000200" },
} as const;

export const DEVICES = {
  A1_PRICE: "E2E-A1-PRICE",
  A1_TPL: "E2E-A1-TPL",
  A1_CAMP: "E2E-A1-CAMP",
  A1_NOTIF: "E2E-A1-NOTIF",
  A1_RBAC: "E2E-A1-RBAC",
  A2_RBAC: "E2E-A2-RBAC",
  B1_ISO: "E2E-B1-ISO",
} as const;

export const LOCATION_A1 = {
  department: "Potraviny E2E",
  aisle: "Ulička 1",
  shelf: "Regál A",
  positions: ["Pozice 01", "Pozice 02", "Pozice 03", "Pozice 04", "Pozice 05", "Pozice 06"],
} as const;

export const TEMPLATES = { BASIC: "Základní šablona", PROMO: "Akční šablona" } as const;

/** Unikátní suffix pro entity vytvářené testem (izolace v rámci jednoho běhu). */
export function uniq(prefix: string): string {
  return `${prefix}-${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`.toUpperCase();
}
