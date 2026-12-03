"use client";

import { useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import { AUTH_NOTICE_KEY, apiFetch, setToken, setRefreshToken } from "@/lib/api";

// 8A-2B-12A: přihlášení má až tři kroky — heslo, druhý faktor (TOTP / záložní kód) a u správce bez MFA povinný zápis.
interface LoginResponse {
  access_token?: string;
  refresh_token?: string;
  must_change_password?: boolean;
  mfa_required?: boolean;
  mfa_enrollment_required?: boolean;
  mfa_token?: string;
  backup_codes?: string[];
}
interface Enrollment { secret: string; otpauth_uri: string; qr_png_base64: string }
type Step = "password" | "code" | "enroll" | "backup";

const INPUT = "w-full rounded-lg border border-gray-300 px-3 py-2 text-sm focus:border-brand-500 focus:outline-none";
const BUTTON = "w-full rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-50";

export default function LoginPage() {
  const router = useRouter();
  const [notice, setNotice] = useState<string | null>(null);
  useEffect(() => {
    try {
      const value = sessionStorage.getItem(AUTH_NOTICE_KEY);
      if (value) {
        setNotice(value);
        sessionStorage.removeItem(AUTH_NOTICE_KEY);
      }
    } catch {
      // sessionStorage nedostupné — zpráva je jen UX.
    }
  }, []);
  const [tenantSlug, setTenantSlug] = useState("demo");
  const [email, setEmail] = useState("admin@demo.example");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [step, setStep] = useState<Step>("password");
  const [mfaToken, setMfaToken] = useState("");
  const [code, setCode] = useState("");
  const [enrollment, setEnrollment] = useState<Enrollment | null>(null);
  const [finished, setFinished] = useState<LoginResponse | null>(null);

  function post<T>(path: string, body: unknown): Promise<T> {
    return apiFetch<T>(path, { method: "POST", body: JSON.stringify(body) });
  }

  function enter(res: LoginResponse) {
    setToken(res.access_token as string);
    setRefreshToken(res.refresh_token as string);
    // SEC-PROD-3: dočasné heslo po admin resetu -> nejdřív povinná změna hesla.
    router.push(res.must_change_password ? "/change-password" : "/dashboard");
  }

  async function run(action: () => Promise<void>, fallback: string) {
    setError(null);
    setLoading(true);
    try {
      await action();
    } catch (err) {
      setError(err instanceof Error ? err.message : fallback);
    } finally {
      setLoading(false);
    }
  }

  function submitPassword(e: React.FormEvent) {
    e.preventDefault();
    void run(async () => {
      const res = await post<LoginResponse>("/api/auth/login", { tenant_slug: tenantSlug, email, password });
      if (!res.mfa_required) return enter(res);
      setMfaToken(res.mfa_token as string);
      setCode("");
      if (res.mfa_enrollment_required) {
        setEnrollment(await post<Enrollment>("/api/auth/login/mfa/enroll/start", { mfa_token: res.mfa_token }));
        setStep("enroll");
      } else {
        setStep("code");
      }
    }, "Přihlášení selhalo");
  }

  function submitCode(e: React.FormEvent) {
    e.preventDefault();
    void run(async () => {
      if (step === "enroll") {
        const res = await post<LoginResponse>("/api/auth/login/mfa/enroll/confirm", { mfa_token: mfaToken, code });
        setFinished(res);
        setStep("backup");                       // záložní kódy se zobrazí jen teď — až po potvrzení se pokračuje dál
      } else {
        enter(await post<LoginResponse>("/api/auth/login/mfa/verify", { mfa_token: mfaToken, code }));
      }
    }, "Ověření selhalo");
  }

  function restart() {
    setStep("password");
    setPassword("");
    setCode("");
    setMfaToken("");
    setEnrollment(null);
    setError(null);
  }

  const codeField = (label: string, hint: string) => (
    <div>
      <label htmlFor="login-mfa-code" className="mb-1 block text-sm font-medium text-gray-700">{label}</label>
      <input id="login-mfa-code" className={INPUT} value={code} onChange={(e) => setCode(e.target.value)} required autoFocus
             autoComplete="one-time-code" inputMode="text" maxLength={32} data-testid="mfa-code" />
      <p className="mt-1 text-xs text-gray-500">{hint}</p>
    </div>
  );

  return (
    <div className="flex min-h-screen items-center justify-center bg-gray-50">
      <div className="w-full max-w-sm rounded-xl border border-gray-200 bg-white p-8 shadow-sm">
        <h1 className="mb-1 text-xl font-semibold">ESL Management System</h1>
        <p className="mb-6 text-sm text-gray-500">
          {step === "password" ? "Přihlaste se do administrace" : step === "code" ? "Dvoufázové ověření"
            : step === "enroll" ? "Nastavení dvoufázového ověření" : "Záložní kódy"}
        </p>
        {notice && step === "password" && (
          <p role="status" className="mb-4 rounded-md bg-green-50 px-3 py-2 text-sm text-green-700">{notice}</p>
        )}

        {step === "password" && (
          <form onSubmit={submitPassword} className="space-y-4">
            <div>
              <label htmlFor="login-tenant" className="mb-1 block text-sm font-medium text-gray-700">Tenant</label>
              <input id="login-tenant" className={INPUT} value={tenantSlug} onChange={(e) => setTenantSlug(e.target.value)} required />
            </div>
            <div>
              <label htmlFor="login-email" className="mb-1 block text-sm font-medium text-gray-700">E-mail</label>
              <input id="login-email" type="email" className={INPUT} value={email} onChange={(e) => setEmail(e.target.value)} required />
            </div>
            <div>
              <label htmlFor="login-password" className="mb-1 block text-sm font-medium text-gray-700">Heslo</label>
              <input id="login-password" type="password" className={INPUT} value={password} onChange={(e) => setPassword(e.target.value)} required />
            </div>
            {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
            <button type="submit" disabled={loading} className={BUTTON}>{loading ? "Přihlašuji…" : "Přihlásit se"}</button>
          </form>
        )}

        {step === "code" && (
          <form onSubmit={submitCode} className="space-y-4" data-testid="mfa-step-code">
            {codeField("Ověřovací kód", "Šestimístný kód z ověřovací aplikace. Nemáte telefon? Zadejte jeden ze záložních kódů.")}
            {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
            <button type="submit" disabled={loading} className={BUTTON}>{loading ? "Ověřuji…" : "Ověřit"}</button>
            <button type="button" onClick={restart} className="w-full text-sm text-gray-500 hover:underline">Zpět na přihlášení</button>
          </form>
        )}

        {step === "enroll" && enrollment && (
          <form onSubmit={submitCode} className="space-y-4" data-testid="mfa-step-enroll">
            <p className="text-sm text-gray-700">
              Účet správce vyžaduje dvoufázové ověření. V telefonu otevřete ověřovací aplikaci (Microsoft Authenticator,
              Google Authenticator, Aegis…) a naskenujte kód.
            </p>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img src={`data:image/png;base64,${enrollment.qr_png_base64}`} alt="QR kód pro ověřovací aplikaci"
                 width={200} height={200} className="mx-auto" data-testid="mfa-qr" />
            <div className="rounded-md bg-gray-50 px-3 py-2 text-xs text-gray-600">
              Nejde skenovat? Zadejte klíč ručně:
              <code className="mt-1 block break-all font-mono text-sm text-gray-900" data-testid="mfa-secret">{enrollment.secret}</code>
            </div>
            {codeField("Kód z aplikace", "Zadejte šestimístný kód, který aplikace právě ukazuje.")}
            {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
            <button type="submit" disabled={loading} className={BUTTON}>{loading ? "Ověřuji…" : "Zapnout ověření"}</button>
            <button type="button" onClick={restart} className="w-full text-sm text-gray-500 hover:underline">Zpět na přihlášení</button>
          </form>
        )}

        {step === "backup" && finished && (
          <div className="space-y-4" data-testid="mfa-step-backup">
            <p className="text-sm text-gray-700">
              Dvoufázové ověření je zapnuté. Uložte si záložní kódy na bezpečné místo — <strong>znovu se nezobrazí</strong>.
              Každý lze použít jednou místo kódu z aplikace.
            </p>
            <ul className="grid grid-cols-2 gap-2 rounded-md bg-gray-50 p-3 font-mono text-sm" data-testid="mfa-backup-codes">
              {(finished.backup_codes ?? []).map((value) => <li key={value}>{value}</li>)}
            </ul>
            <button type="button" className={BUTTON} onClick={() => enter(finished)}>Kódy mám uložené, pokračovat</button>
          </div>
        )}

        {step === "password" && (
          <p className="mt-6 text-xs text-gray-400">
            Demo přihlášení: tenant <code>demo</code>, e-mail <code>admin@demo.example</code>, heslo dle README (po seedu).
          </p>
        )}
      </div>
    </div>
  );
}
