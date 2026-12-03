"use client";

// NOTIFY-2: kategorie × kanál + minimální závažnost. E-mail je defaultně vypnutý; pokud
// e-mailový kanál není na serveru aktivní, volba se uloží, ale nic se neodesílá.
import { useEffect, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import { NotificationPreferenceItem, NotificationPreferences } from "@/types";

export default function NotificationPreferencesPage() {
  const { data, mutate } = useSWR("/api/notifications/preferences", (p: string) => apiFetch<NotificationPreferences>(p));
  const [items, setItems] = useState<NotificationPreferenceItem[]>([]);
  const [message, setMessage] = useState<string | null>(null);

  useEffect(() => {
    if (data) setItems(data.items);
  }, [data]);

  function update(index: number, patch: Partial<NotificationPreferenceItem>) {
    setItems((prev) => prev.map((it, i) => (i === index ? { ...it, ...patch } : it)));
  }

  async function save() {
    setMessage(null);
    try {
      const saved = await apiFetch<NotificationPreferences>("/api/notifications/preferences", {
        method: "PUT",
        body: JSON.stringify(
          items.map(({ channel, category, enabled, min_severity }) => ({ channel, category, enabled, min_severity }))
        ),
      });
      mutate(saved, false);
      setMessage("Nastavení uloženo.");
    } catch (err) {
      setMessage(err instanceof Error ? err.message : "Uložení selhalo.");
    }
  }

  return (
    <AppShell>
      <h1 className="mb-4 text-lg font-semibold">Nastavení upozornění</h1>
      {data && !data.email_server_enabled && (
        <p className="mb-4 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 text-sm text-amber-800">
          E-mailový kanál není na serveru aktivní — e-mailová nastavení se uloží, ale žádné e-maily se neodesílají.
        </p>
      )}
      <table className="w-full text-sm">
        <thead>
          <tr className="text-left text-gray-500">
            <th className="py-2">Kanál</th>
            <th>Kategorie</th>
            <th>Zapnuto</th>
            <th>Minimální závažnost</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {items.map((it, i) => (
            <tr key={`${it.channel}-${it.category}`} className="border-t border-gray-100">
              <td className="py-2">{it.channel === "IN_APP" ? "V aplikaci" : "E-mail"}</td>
              <td>{it.category_label}</td>
              <td>
                <input
                  type="checkbox"
                  checked={it.enabled}
                  onChange={(e) => update(i, { enabled: e.target.checked })}
                  aria-label={`${it.channel} ${it.category_label}`}
                />
              </td>
              <td>
                <select
                  className="rounded-md border border-gray-300 px-2 py-1"
                  value={it.min_severity}
                  onChange={(e) => update(i, { min_severity: e.target.value as NotificationPreferenceItem["min_severity"] })}
                >
                  {data?.severities.map((s) => (
                    <option key={s} value={s}>
                      {s}
                    </option>
                  ))}
                </select>
              </td>
              <td className="text-xs text-gray-400">{it.is_default ? "výchozí" : ""}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="mt-3 text-xs text-gray-500">
        Upozornění dostáváte jen k prodejnám a oblastem, ke kterým máte přístup. E-maily jsou agregované (souhrn za
        prodejnu a kategorii) a neobsahují ceny ani produktová data.
      </p>
      <button onClick={save} className="mt-4 rounded-md bg-brand-600 px-4 py-2 text-sm font-medium text-white hover:bg-brand-700">
        Uložit
      </button>
      {message && <p className="mt-2 text-sm text-gray-600">{message}</p>}
    </AppShell>
  );
}
