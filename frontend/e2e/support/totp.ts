/**
 * 8A-2B-12A: TOTP (RFC 6238, SHA-1, 30 s, 6 číslic) pro přihlášení správců v E2E — jen node:crypto, žádná závislost.
 * Tajemství generuje runner (scripts/e2e.py -> E2E_MFA_SECRET) a seed ho zapíše správcovským účtům; nikde se neloguje.
 */
import { createHmac } from "node:crypto";

const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
export const TOTP_STEP_MS = 30_000;

function base32Decode(value: string): Buffer {
  let bits = "";
  for (const char of value.replace(/=+$/, "").toUpperCase()) {
    const index = ALPHABET.indexOf(char);
    if (index < 0) throw new Error("E2E_MFA_SECRET není base32");
    bits += index.toString(2).padStart(5, "0");
  }
  const bytes = bits.match(/.{8}/g) ?? [];
  return Buffer.from(bytes.map((byte) => parseInt(byte, 2)));
}

export function mfaSecret(): string {
  const secret = process.env.E2E_MFA_SECRET ?? "";
  if (secret.length < 16) throw new Error("E2E_MFA_SECRET chybí (generuje ho scripts/e2e.py).");
  return secret;
}

export function totp(secret: string = mfaSecret(), at: number = Date.now()): string {
  const counter = Buffer.alloc(8);
  counter.writeBigUInt64BE(BigInt(Math.floor(at / TOTP_STEP_MS)));
  const digest = createHmac("sha1", base32Decode(secret)).update(counter).digest();
  const offset = digest[digest.length - 1] & 0x0f;
  const binary = (digest.readUInt32BE(offset) & 0x7fffffff) % 1_000_000;
  return binary.toString().padStart(6, "0");
}

/** Počká na začátek dalšího časového kroku (kód jednoho kroku jde u téhož účtu použít jen jednou). */
export async function nextTotpStep(): Promise<void> {
  const wait = TOTP_STEP_MS - (Date.now() % TOTP_STEP_MS) + 250;
  await new Promise((resolve) => setTimeout(resolve, wait));
}
