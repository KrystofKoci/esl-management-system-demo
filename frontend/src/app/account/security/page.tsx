"use client";

import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";

// 8A-2B-12B: správa vlastního dvoufázového ověření — stav, zapnutí (role bez povinného MFA), nové záložní kódy
// (staré přestanou platit) a vypnutí (jen kde MFA není povinné). Všechna pravidla vynucuje backend.
interface MfaStatus { enabled: boolean; required: boolean; enrolled_at: string | null; backup_codes_left: number }
interface Enrollment { secret: string; otpauth_uri: string; qr_png_base64: string }

const INPUT = "w-full rounded-lg border border-gray-300 px-3 py-2 text-sm focus:border-brand-500 focus:outline-none";
const PRIMARY = "rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-50";
const SECONDARY = "rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-50";

export default function AccountSecurityPage() {
  const { data: status, mutate } = useSWR("/api/auth/mfa", (path: string) => apiFetch<MfaStatus>(path));
  const [enrollment, setEnrollment] = useState<Enrollment | null>(null);
  const [code, setCode] = useState("");
  const [password, setPassword] = useState("");
  const [codes, setCodes] = useState<string[] | null>(null);
  const [mode, setMode] = useState<"idle" | "regenerate" | "disable">("idle");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function run(action: () => Promise<void>) {
    setBusy(true);
    setError(null);
    try {
      await action();
      setCode("");
      setPassword("");
      await mutate();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Akce se nezdařila");
    } finally {
      setBusy(false);
    }
  }
  const post = <T,>(path: string, body?: unknown) => apiFetch<T>(path, { method: "POST", body: body ? JSON.stringify(body) : undefined });

  const start = () => run(async () => setEnrollment(await post<Enrollment>("/api/auth/mfa/setup/start")));
  const confirm = () => run(async () => {
    setCodes((await post<{ backup_codes: string[] }>("/api/auth/mfa/setup/confirm", { code })).backup_codes);
    setEnrollment(null);
  });
  const regenerate = () => run(async () => {
    setCodes((await post<{ backup_codes: string[] }>("/api/auth/mfa/backup-codes", { code })).backup_codes);
    setMode("idle");
  });
  const disable = () => run(async () => {
    await post("/api/auth/mfa/disable", { current_password: password, code });
    setMode("idle");
    setCodes(null);
  });

  const codeInput = (
    <input value={code} onChange={(e) => setCode(e.target.value)} className={INPUT} autoComplete="one-time-code" maxLength={32}
           aria-label="Kód z aplikace nebo záložní kód" data-testid="account-mfa-code" placeholder="Kód z aplikace" />
  );

  return (
    <AppShell>
      <h1 className="mb-6 text-lg font-semibold">Dvoufázové ověření</h1>
      <div className="max-w-xl space-y-4 rounded-xl border border-gray-200 bg-white p-6" data-testid="account-mfa">
        {!status && <p className="text-sm text-gray-400">Načítám…</p>}
        {status && (
          <p className="text-sm text-gray-700" data-testid="account-mfa-status" data-enabled={status.enabled}>
            Stav: <strong>{status.enabled ? "zapnuto" : "vypnuto"}</strong>
            {status.required && " — pro vaši roli povinné"}
            {status.enabled && <> · zbývá záložních kódů: <strong data-testid="account-mfa-left">{status.backup_codes_left}</strong></>}
          </p>
        )}

        {codes && (
          <div className="rounded-md border border-amber-200 bg-amber-50 p-4 text-sm text-amber-900" data-testid="account-mfa-codes">
            <p>Nové záložní kódy — uložte si je hned, <strong>znovu se nezobrazí</strong>. Dřívější kódy už neplatí.</p>
            <ul className="mt-2 grid grid-cols-2 gap-2 font-mono">{codes.map((value) => <li key={value}>{value}</li>)}</ul>
            <button onClick={() => setCodes(null)} className="mt-3 text-xs font-medium underline">Kódy mám uložené</button>
          </div>
        )}

        {status && !status.enabled && !enrollment && (
          <button onClick={start} disabled={busy} className={PRIMARY}>Zapnout dvoufázové ověření</button>
        )}
        {enrollment && (
          <div className="space-y-3">
            <p className="text-sm text-gray-700">Naskenujte kód ověřovací aplikací a zadejte šestimístný kód, který ukáže.</p>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img src={`data:image/png;base64,${enrollment.qr_png_base64}`} alt="QR kód pro ověřovací aplikaci" width={200} height={200} />
            <code className="block break-all font-mono text-sm" data-testid="account-mfa-secret">{enrollment.secret}</code>
            {codeInput}
            <button onClick={confirm} disabled={busy || !code} className={PRIMARY}>Potvrdit a zapnout</button>
          </div>
        )}

        {status?.enabled && mode === "idle" && (
          <div className="flex flex-wrap gap-2">
            <button onClick={() => setMode("regenerate")} className={SECONDARY}>Vygenerovat nové záložní kódy</button>
            {!status.required && <button onClick={() => setMode("disable")} className={SECONDARY}>Vypnout</button>}
          </div>
        )}
        {status?.enabled && mode === "regenerate" && (
          <div className="space-y-3">
            <p className="text-sm text-gray-700">Potvrďte kódem z aplikace. Stávající záložní kódy přestanou platit.</p>
            {codeInput}
            <button onClick={regenerate} disabled={busy || !code} className={PRIMARY}>Vygenerovat nové kódy</button>
          </div>
        )}
        {status?.enabled && mode === "disable" && (
          <div className="space-y-3">
            <input type="password" value={password} onChange={(e) => setPassword(e.target.value)} className={INPUT}
                   aria-label="Aktuální heslo" placeholder="Aktuální heslo" />
            {codeInput}
            <button onClick={disable} disabled={busy || !code || !password} className={PRIMARY}>Vypnout dvoufázové ověření</button>
          </div>
        )}
        {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
      </div>
    </AppShell>
  );
}
