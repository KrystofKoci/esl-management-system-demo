import { NextRequest, NextResponse } from "next/server";

/**
 * 8A-2B-12A: Content-Security-Policy s nonce pro každou odpověď se stránkou (DEVELOPMENT/SECURITY.md).
 *
 * script-src nemá 'unsafe-inline' ani 'unsafe-eval' — skripty Next.js dostanou nonce ('strict-dynamic' pokryje
 * jimi načtené chunky). Výjimky:
 *  - vývojový server (`next dev`) potřebuje 'unsafe-eval' pro React Refresh; produkční build ho nemá,
 *  - style-src-attr má 'unsafe-inline': React vykresluje atributy `style` a ty nonce nést nemohou. Prvky <style>
 *    nonce mít musí (ve vývoji ne — `next dev` vkládá styly bez nonce). Skriptů se žádná z výjimek netýká.
 * connect-src = vlastní origin + API (NEXT_PUBLIC_API_BASE_URL, v produkci prázdné = stejný origin přes reverse proxy).
 */
// Stejné pravidlo jako src/lib/api.ts: explicitní NEXT_PUBLIC_API_BASE_URL, jinak v produkci stejný origin a ve vývoji :8000.
const API_BASE = process.env.NEXT_PUBLIC_API_BASE_URL ?? (process.env.NODE_ENV === "production" ? "" : "http://localhost:8000");
const API_ORIGIN = (() => {
  try {
    return API_BASE ? new URL(API_BASE).origin : "";
  } catch {
    return "";
  }
})();

export function buildCsp(nonce: string, isDev: boolean): string {
  const api = API_ORIGIN ? ` ${API_ORIGIN}` : "";
  return [
    "default-src 'self'",
    `script-src 'self' 'nonce-${nonce}' 'strict-dynamic'${isDev ? " 'unsafe-eval'" : ""}`,
    // Prvky <style> jen s nonce; 'unsafe-inline' je povolené JEN pro atributy style (viz hlavička).
    isDev ? "style-src 'self' 'unsafe-inline'" : `style-src 'self' 'nonce-${nonce}'`,
    "style-src-attr 'unsafe-inline'",
    `img-src 'self' data: blob:${api}`,
    "font-src 'self'",
    `connect-src 'self'${api}${isDev ? " ws: wss:" : ""}`,
    "object-src 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "frame-ancestors 'none'",
    "frame-src 'none'",
    "worker-src 'self' blob:",
    "manifest-src 'self'",
  ].join("; ");
}

export function middleware(request: NextRequest) {
  const nonce = Buffer.from(crypto.randomUUID()).toString("base64");
  const csp = buildCsp(nonce, process.env.NODE_ENV === "development");
  const requestHeaders = new Headers(request.headers);
  requestHeaders.set("x-nonce", nonce);
  requestHeaders.set("Content-Security-Policy", csp);          // Next.js si z něj přečte nonce pro své skripty
  const response = NextResponse.next({ request: { headers: requestHeaders } });
  response.headers.set("Content-Security-Policy", csp);
  response.headers.set("X-Content-Type-Options", "nosniff");
  response.headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
  response.headers.set("X-Frame-Options", "DENY");
  response.headers.set(
    "Permissions-Policy",
    "accelerometer=(), camera=(), geolocation=(), gyroscope=(), magnetometer=(), microphone=(), payment=(), usb=(), browsing-topics=()",
  );
  return response;
}

export const config = {
  // Stránky a data; statické soubory buildu (obsahově hashované) a obrázky politiku nepotřebují.
  matcher: [{ source: "/((?!_next/static|_next/image|favicon.ico).*)", missing: [{ type: "header", key: "next-router-prefetch" }, { type: "header", key: "purpose", value: "prefetch" }] }],
};
