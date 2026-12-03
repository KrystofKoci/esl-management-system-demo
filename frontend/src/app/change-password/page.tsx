"use client";

// SEC-PROD-3: změna vlastního hesla (i povinná po admin resetu). Po úspěchu backend revokuje
// VŠECHNY sessions uživatele -> frontend smaže lokální tokeny a vyžaduje nové přihlášení.
import { useRouter } from "next/navigation";
import { useState } from "react";
import { mutate as swrMutate } from "swr";
import AppShell from "@/components/AppShell";
import { AUTH_NOTICE_KEY, apiFetch, clearRefreshToken, clearToken } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";

const MIN_LENGTH = 12;
const MAX_BYTES = 72; // bcrypt limit — stejné pravidlo jako backend app/core/password_policy.py

function policyError(password: string): string | null {
  if (password.length < MIN_LENGTH) return `Nové heslo musí mít alespoň ${MIN_LENGTH} znaků.`;
  if (new TextEncoder().encode(password).length > MAX_BYTES) {
    return `Nové heslo je příliš dlouhé (maximálně ${MAX_BYTES} bajtů v UTF-8).`;
  }
  return null;
}

export default function ChangePasswordPage() {
  const router = useRouter();
  const { user } = useCurrentUser();
  const [current, setCurrent] = useState("");
  const [next, setNext] = useState("");
  const [confirm, setConfirm] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    const localError = policyError(next) ?? (next !== confirm ? "Nová hesla se neshodují." : null);
    if (localError) {
      setError(localError);
      return;
    }
    setSubmitting(true);
    try {
      await apiFetch("/api/auth/change-password", {
        method: "POST",
        body: JSON.stringify({ current_password: current, new_password: next }),
      });
      // Server už revokoval všechny sessions (i tuto) — lokálně odhlásit a vyžádat nový login.
      clearToken();
      clearRefreshToken();
      swrMutate("/api/auth/me", undefined, false);
      try {
        sessionStorage.setItem(AUTH_NOTICE_KEY, "Heslo bylo změněno. Přihlaste se prosím novým heslem.");
      } catch {
        // jen UX zpráva
      }
      router.replace("/login");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Změna hesla se nezdařila.");
      setSubmitting(false);
    }
  }

  const input = "w-full rounded-lg border border-gray-300 px-3 py-2 text-sm focus:border-brand-500 focus:outline-none";

  return (
    <AppShell>
      <div className="max-w-md">
        <h1 className="mb-1 text-lg font-semibold">Změna hesla</h1>
        {user?.must_change_password ? (
          <p role="status" className="mb-4 rounded-md bg-amber-50 px-3 py-2 text-sm text-amber-800">
            Administrátor vám nastavil dočasné heslo. Před pokračováním si nastavte vlastní nové heslo.
          </p>
        ) : (
          <p className="mb-4 text-sm text-gray-500">Po změně hesla budete odhlášeni ze všech zařízení.</p>
        )}
        <form onSubmit={handleSubmit} className="space-y-4 rounded-xl border border-gray-200 bg-white p-5">
          <div>
            <label htmlFor="cp-current" className="mb-1 block text-sm font-medium text-gray-700">Aktuální heslo</label>
            <input id="cp-current" type="password" autoComplete="current-password" className={input}
              value={current} onChange={(e) => setCurrent(e.target.value)} required />
          </div>
          <div>
            <label htmlFor="cp-new" className="mb-1 block text-sm font-medium text-gray-700">Nové heslo</label>
            <input id="cp-new" type="password" autoComplete="new-password" className={input}
              value={next} onChange={(e) => setNext(e.target.value)} required />
            <p className="mt-1 text-xs text-gray-400">Alespoň {MIN_LENGTH} znaků, nejvýše {MAX_BYTES} bajtů.</p>
          </div>
          <div>
            <label htmlFor="cp-confirm" className="mb-1 block text-sm font-medium text-gray-700">Nové heslo znovu</label>
            <input id="cp-confirm" type="password" autoComplete="new-password" className={input}
              value={confirm} onChange={(e) => setConfirm(e.target.value)} required />
          </div>
          {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
          <button type="submit" disabled={submitting}
            className="w-full rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-50">
            {submitting ? "Ukládám…" : "Změnit heslo"}
          </button>
        </form>
      </div>
    </AppShell>
  );
}
