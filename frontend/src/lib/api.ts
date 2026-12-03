// DEPLOY-2: production build (`next build`, NODE_ENV=production) volá same-origin relativní "/api/..."
// přes reverse proxy. Next.js 14 PRÁZDNOU NEXT_PUBLIC_* proměnnou do bundlu neinlinuje (v prohlížeči
// je pak undefined), proto fallback rozhoduje inlinovaný NODE_ENV — ne `||`/prázdný string.
// Explicitně nastavená NEXT_PUBLIC_API_BASE_URL má vždy přednost; dev (next dev) fallback
// zůstává http://localhost:8000.
const API_BASE_URL =
  process.env.NEXT_PUBLIC_API_BASE_URL ??
  (process.env.NODE_ENV === "production" ? "" : "http://localhost:8000");

// SEC-PROD-3: jednorázová zpráva pro /login (např. po změně hesla), v sessionStorage.
export const AUTH_NOTICE_KEY = "esl_auth_notice";

function getToken(): string | null {
  if (typeof window === "undefined") return null;
  return localStorage.getItem("access_token");
}

export function setToken(token: string) {
  localStorage.setItem("access_token", token);
}

export function clearToken() {
  localStorage.removeItem("access_token");
}

function getRefreshToken(): string | null {
  if (typeof window === "undefined") return null;
  return localStorage.getItem("refresh_token");
}

export function setRefreshToken(token: string) {
  localStorage.setItem("refresh_token", token);
}

export function clearRefreshToken() {
  localStorage.removeItem("refresh_token");
}

interface FastAPIValidationErrorItem {
  loc?: (string | number)[];
  msg?: string;
  type?: string;
}

// PROMO-3A5 Campaign schedule/PATCH validation shape (viz
// app/api/routes/campaigns.py::_raise_from_service_error,
// CampaignScheduleValidationError) — `message` je už hotová, čitelná věta
// ("Kampaň nelze naplánovat: ..."), `errors` je stejný obsah rozpitvaný na
// jednotlivé položky pro případné budoucí strukturované zobrazení.
interface CampaignValidationErrorDetail {
  message?: string;
  errors?: string[];
}

/**
 * FastAPI/Pydantic (+ Campaign API) vrací `detail` ve třech různých tvarech:
 * - string, pro ručně vyhozené HTTPException(detail="...") (401, 403, 404, 409, ...)
 * - pole validačních chyb, pro 422 Unprocessable Entity: [{loc, msg, type}, ...]
 * - PROMO-3A6B: `{message, errors: string[]}` pro Campaign schedule/PATCH
 *   validaci (`CampaignScheduleValidationError`) — bez tohoto rozlišení by
 *   `new Error(detail)` u objektu/pole vytvořilo text "[object Object]".
 */
function formatApiErrorDetail(detail: unknown): string | null {
  if (typeof detail === "string") return detail;

  if (Array.isArray(detail)) {
    const messages = (detail as FastAPIValidationErrorItem[])
      .map((item) => {
        const field = item.loc && item.loc.length > 0 ? item.loc[item.loc.length - 1] : null;
        return field ? `${field}: ${item.msg ?? "neplatná hodnota"}` : item.msg;
      })
      .filter((m): m is string => Boolean(m));
    if (messages.length > 0) return messages.join("; ");
  }

  if (detail && typeof detail === "object" && !Array.isArray(detail)) {
    const obj = detail as CampaignValidationErrorDetail;
    if (typeof obj.message === "string" && obj.message.trim()) return obj.message;
    if (Array.isArray(obj.errors)) {
      const errs = obj.errors.filter((e): e is string => typeof e === "string");
      if (errs.length > 0) return errs.join("; ");
    }
  }

  return null;
}

// PROMO-3A6B: nese HTTP status, aby volající mohli reagovat specificky na
// 409 (např. Campaign `expected_version` konflikt) bez parsování textu
// zprávy. Zůstává `instanceof Error` kompatibilní — existující `err
// instanceof Error ? err.message : "..."` volání napříč frontendem (viz
// esl/page.tsx, products/page.tsx, ...) fungují beze změny.
export class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

// Sdílený refresh mechanismus (bod 5 zadání): pokud několik requestů dostane
// 401 souběžně, všechny čekají na TENTÝŽ Promise místo spuštění vlastního
// refresh requestu. Po dokončení (úspěch i selhání) se refreshPromise vynuluje,
// aby další budoucí 401 mohl spustit nový refresh.
let refreshPromise: Promise<boolean> | null = null;

// SEC-PROD-3: backend rotuje refresh token a opětovné použití už rotovaného tokenu bere jako
// krádež (revokuje celou session). Proto:
//  - v rámci záložky jeden sdílený refresh (refreshPromise výše),
//  - napříč záložkami Web Lock: druhá záložka po získání zámku zjistí, že token v localStorage
//    už mezitím rotovala jiná záložka, a jen převezme nový pár — nikdy nepošle starý token znovu.
const REFRESH_LOCK = "esl-auth-refresh";

async function performTokenRefresh(): Promise<boolean> {
  const startToken = getRefreshToken();
  if (!startToken) return false;
  const locks = typeof navigator !== "undefined" ? (navigator as Navigator & { locks?: LockManager }).locks : undefined;
  if (!locks) return doTokenRefresh(startToken);
  return locks.request(REFRESH_LOCK, async () => {
    const current = getRefreshToken();
    if (!current) return false;
    if (current !== startToken) return true; // jiná záložka už rotovala — použij její tokeny
    return doTokenRefresh(current);
  });
}

async function doTokenRefresh(refreshToken: string): Promise<boolean> {
  try {
    // Přímý fetch, NE přes apiFetch — /api/auth/refresh nesmí sám procházet
    // 401-retry logikou apiFetch, jinak hrozí nekonečná rekurze (bod 4 zadání).
    const res = await fetch(`${API_BASE_URL}/api/auth/refresh`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refresh_token: refreshToken }),
    });
    if (!res.ok) return false;

    const data = await res.json();
    setToken(data.access_token);
    if (data.refresh_token) setRefreshToken(data.refresh_token);
    return true;
  } catch {
    return false;
  }
}

/**
 * SEC-PROD-3: skutečné odhlášení — server revokuje refresh session (a access tokeny s jejím sid).
 * Lokální tokeny se smažou VŽDY, i když request selže (offline, 5xx).
 */
export async function logout(): Promise<void> {
  const refreshToken = getRefreshToken();
  try {
    if (refreshToken) {
      await fetch(`${API_BASE_URL}/api/auth/logout`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ refresh_token: refreshToken }),
        keepalive: true,
      });
    }
  } catch {
    // Server-side revokace se nepovedla (síť) — lokální odhlášení proběhne i tak.
  } finally {
    clearToken();
    clearRefreshToken();
  }
}

function refreshAccessToken(): Promise<boolean> {
  if (!refreshPromise) {
    refreshPromise = performTokenRefresh().finally(() => {
      refreshPromise = null;
    });
  }
  return refreshPromise;
}

export async function apiFetch<T>(path: string, options: RequestInit = {}, _isRetry = false): Promise<T> {
  const token = getToken();
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(options.headers as Record<string, string>),
  };
  if (token) headers["Authorization"] = `Bearer ${token}`;

  const res = await fetch(`${API_BASE_URL}${path}`, { ...options, headers });

  // E2E-2: 401 z /api/auth/login = špatné přihlašovací údaje (chyba formuláře), NE vypršelá
  // session — nesmí spustit refresh ani redirect (reload /login by hlášku o chybě zahodil).
  if (res.status === 401 && typeof window !== "undefined" && !path.startsWith("/api/auth/login")) {
    // Nejdřív zkus tichou obnovu přes refresh token — ale jen jednou (_isRetry)
    // a nikdy pro samotný /api/auth/refresh (ten jde navíc mimo apiFetch,
    // viz performTokenRefresh) — bez těchto dvou pojistek by hrozila
    // nekonečná smyčka 401 -> refresh -> retry -> 401 -> ...
    if (!_isRetry && path !== "/api/auth/refresh") {
      const refreshed = await refreshAccessToken();
      if (refreshed) {
        return apiFetch<T>(path, options, true);
      }
    }
    clearToken();
    clearRefreshToken();
    window.location.href = "/login";
    throw new Error("Nepřihlášeno");
  }

  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    const message = formatApiErrorDetail(body?.detail);
    throw new ApiError(message || `Chyba API: ${res.status}`, res.status);
  }

  if (res.status === 204) return undefined as T;
  return res.json();
}

// 8A-2B-10: binární odpověď (náhled cenovky z ArtifactStore). 404 = náhled není k dispozici -> null.
export async function apiFetchBlob(path: string, _isRetry = false): Promise<Blob | null> {
  const token = getToken();
  const res = await fetch(`${API_BASE_URL}${path}`, { headers: token ? { Authorization: `Bearer ${token}` } : {} });
  if (res.status === 401 && !_isRetry && typeof window !== "undefined" && (await refreshAccessToken())) {
    return apiFetchBlob(path, true);
  }
  if (res.status === 404) return null;
  if (!res.ok) throw new ApiError(`Chyba API: ${res.status}`, res.status);
  return res.blob();
}

// 8A-2B-11: stažení souboru (CSV export) s autorizací — odkaz <a href> by hlavičku Authorization neposlal.
export async function apiDownload(path: string, fallbackName: string, _isRetry = false): Promise<void> {
  const token = getToken();
  const res = await fetch(`${API_BASE_URL}${path}`, { headers: token ? { Authorization: `Bearer ${token}` } : {} });
  if (res.status === 401 && !_isRetry && typeof window !== "undefined" && (await refreshAccessToken())) {
    return apiDownload(path, fallbackName, true);
  }
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new ApiError(formatApiErrorDetail(body?.detail) || `Chyba API: ${res.status}`, res.status);
  }
  const named = /filename="([^"]+)"/.exec(res.headers.get("Content-Disposition") ?? "");
  const url = URL.createObjectURL(await res.blob());
  const link = document.createElement("a");
  link.href = url;
  link.download = named ? named[1] : fallbackName;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

export { API_BASE_URL };

