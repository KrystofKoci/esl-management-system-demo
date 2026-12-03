"use client";

import { useState } from "react";
import { apiFetch } from "@/lib/api";
import type { ManagedUser } from "@/types";

/**
 * 8A-2B-12B: akce správce nad účtem jiného uživatele — reset MFA (ztracený telefon), export osobních údajů (žádost
 * subjektu údajů) a „zapomenout uživatele“ (nevratná pseudonymizace, potvrzuje se opsáním e-mailu).
 * Oprávnění i všechna pravidla (poslední správce, vlastní účet, cizí tenant) vynucuje backend.
 */
const BUTTON = "ml-2 rounded-md border px-3 py-1 text-xs font-medium disabled:opacity-40";

export default function UserPrivacyActions({ user, onChanged }: { user: ManagedUser; onChanged: () => void }) {
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [forgetting, setForgetting] = useState(false);
  const [confirmEmail, setConfirmEmail] = useState("");

  async function run(action: () => Promise<string>) {
    setBusy(true);
    setError(null);
    setMessage(null);
    try {
      setMessage(await action());
      onChanged();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Akce se nezdařila");
    } finally {
      setBusy(false);
    }
  }

  const resetMfa = () => run(async () => {
    await apiFetch(`/api/users/${user.id}/mfa/reset`, { method: "POST" });
    return "Dvoufázové ověření bylo zrušeno. Uživatel byl odhlášen ze všech zařízení.";
  });

  const exportData = () => run(async () => {
    const data = await apiFetch<unknown>(`/api/users/${user.id}/personal-data`);
    const url = URL.createObjectURL(new Blob([JSON.stringify(data, null, 2)], { type: "application/json" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = `osobni-udaje-${user.id}.json`;
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
    return "Export osobních údajů byl stažen.";
  });

  const forget = () => run(async () => {
    await apiFetch(`/api/users/${user.id}/forget`, { method: "POST", body: JSON.stringify({ confirm_email: confirmEmail }) });
    setForgetting(false);
    setConfirmEmail("");
    return "Uživatel byl zapomenut.";
  });

  if (user.forgotten) {
    return <span className="ml-2 text-xs text-gray-400" data-testid={`user-forgotten-${user.id}`}>zapomenutý účet</span>;
  }
  return (
    <span data-testid={`user-privacy-${user.email}`}>
      {user.mfa_enabled && (
        <button onClick={resetMfa} disabled={busy} aria-label={`Zrušit dvoufázové ověření uživatele ${user.email}`}
                className={`${BUTTON} border-amber-300 text-amber-800 hover:bg-amber-50`}>
          Zrušit MFA
        </button>
      )}
      <button onClick={exportData} disabled={busy} aria-label={`Exportovat osobní údaje uživatele ${user.email}`}
              className={`${BUTTON} border-gray-300 text-gray-700 hover:bg-gray-50`}>
        Export údajů
      </button>
      <button onClick={() => { setForgetting(!forgetting); setError(null); setMessage(null); }} disabled={busy}
              aria-label={`Zapomenout uživatele ${user.email}`} className={`${BUTTON} border-red-300 text-red-700 hover:bg-red-50`}>
        Zapomenout
      </button>
      {forgetting && (
        <span className="mt-2 block rounded-md border border-red-200 bg-red-50 p-3 text-xs text-red-800" data-testid="forget-confirm">
          Nevratné: jméno a e-mail nahradí pseudonym, účet se deaktivuje, relace a MFA se smažou. Audit zůstane.
          Pro potvrzení opište e-mail účtu:
          <input value={confirmEmail} onChange={(e) => setConfirmEmail(e.target.value)} aria-label="Potvrzení e-mailem"
                 className="mt-2 block w-full rounded-md border border-red-300 bg-white px-2 py-1 text-sm text-gray-900" />
          <button onClick={forget} disabled={busy || confirmEmail.trim().toLowerCase() !== user.email.toLowerCase()}
                  className="mt-2 rounded-md bg-red-600 px-3 py-1 text-xs font-medium text-white disabled:opacity-40">
            Ano, zapomenout uživatele
          </button>
        </span>
      )}
      {message && <span role="status" className="mt-1 block text-xs text-green-700">{message}</span>}
      {error && <span role="alert" className="mt-1 block text-xs text-red-600">{error}</span>}
    </span>
  );
}
