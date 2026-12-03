/**
 * E2E-2: jediné místo, kde je definovaný cíl E2E testů.
 *
 * baseURL je NATVRDO izolovaná E2E proxy (Caddy `tls internal`) uvnitř compose sítě
 * `esl-e2e`. Nečte se z žádné proměnné prostředí — žádný test tak nemůže omylem
 * mířit na dev ani produkční URL. Jakýkoli request prohlížeče na jiný host se
 * blokuje (viz fixtures.ts), API klient jiný host odmítne.
 */
export const E2E_HOST = "proxy-e2e";
export const E2E_BASE_URL = `https://${E2E_HOST}`;
export const ARTIFACTS_DIR = "/artifacts";
export const AUTH_DIR = "/tmp/e2e-auth";

export function assertE2EEnvironment(): void {
  if (process.env.ESL_E2E_STACK !== "esl-e2e") {
    throw new Error(
      "E2E testy běží VÝHRADNĚ v izolovaném stacku (python scripts/e2e.py) — chybí ESL_E2E_STACK=esl-e2e.",
    );
  }
  for (const name of ["PLAYWRIGHT_BASE_URL", "BASE_URL", "E2E_BASE_URL"]) {
    if (process.env[name]) {
      throw new Error(`${name} je nastavené — cíl E2E testů nelze přepsat (je pevně ${E2E_BASE_URL}).`);
    }
  }
}

export function e2ePassword(): string {
  const password = process.env.E2E_USER_PASSWORD ?? "";
  if (password.length < 12) throw new Error("E2E_USER_PASSWORD chybí (generuje ho scripts/e2e.py).");
  return password;
}

export function assertE2EUrl(url: string): void {
  const parsed = new URL(url, E2E_BASE_URL);
  if (parsed.hostname !== E2E_HOST || parsed.protocol !== "https:") {
    throw new Error(`Request mimo E2E stack odmítnut: ${parsed.origin}`);
  }
}
