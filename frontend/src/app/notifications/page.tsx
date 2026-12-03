"use client";

// NOTIFY-2: stránka notifikací a událostí. Tři RŮZNÉ stavy, které se nemíchají:
//   • Nepřečteno       — uživatel notifikaci ještě neviděl (per-user read_at),
//   • Otevřený incident — problém stále trvá (SystemEvent.is_resolved = false),
//   • Vyřešeno         — incident skončil (automaticky nebo ručně).
// Přečtení notifikace incident NEVYŘEŠÍ; vyřešení jen přes „Vyřešit incident“ (can_resolve ze serveru).
import Link from "next/link";
import { useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { ApiError, apiFetch } from "@/lib/api";
import { EventPage, NotificationFeed, Store } from "@/types";

const PAGE = 20;
const CATEGORIES: Record<string, string> = {
  DEVICE_HEALTH: "Stav zařízení",
  UPDATE_FAILURE: "Selhání aktualizací",
  INTEGRATION: "Integrace (ERP)",
  SYSTEM: "Systém",
};
const SEVERITY_STYLE: Record<string, string> = {
  CRITICAL: "bg-red-100 text-red-700",
  WARNING: "bg-amber-100 text-amber-700",
  INFO: "bg-gray-100 text-gray-600",
};

function IncidentBadge({ resolved }: { resolved: boolean }) {
  return resolved ? (
    <span data-testid="incident-status" className="rounded bg-green-100 px-1.5 py-0.5 text-[11px] font-medium text-green-700">Vyřešeno</span>
  ) : (
    <span data-testid="incident-status" className="rounded bg-red-100 px-1.5 py-0.5 text-[11px] font-medium text-red-700">Otevřený incident</span>
  );
}

function RetryBadge({ show }: { show: boolean }) {
  return show ? (
    <span className="rounded bg-purple-100 px-1.5 py-0.5 text-[11px] font-medium text-purple-700">Retry vyčerpány</span>
  ) : null;
}

function query(params: Record<string, string | number | undefined>) {
  const q = Object.entries(params)
    .filter(([, v]) => v !== undefined && v !== "")
    .map(([k, v]) => `${k}=${encodeURIComponent(String(v))}`)
    .join("&");
  return q ? `?${q}` : "";
}

export default function NotificationsPage() {
  const [tab, setTab] = useState<"notifications" | "events">("notifications");
  const [offset, setOffset] = useState(0);
  const [read, setRead] = useState("all");
  const [incident, setIncident] = useState("all");
  const [severity, setSeverity] = useState("");
  const [category, setCategory] = useState("");
  const [storeId, setStoreId] = useState("");
  const [error, setError] = useState<string | null>(null);

  const { data: stores } = useSWR("/api/stores", (p: string) => apiFetch<Store[]>(p), { shouldRetryOnError: false });
  const notifKey =
    tab === "notifications"
      ? `/api/notifications${query({ limit: PAGE, offset, read, incident, severity, category, store_id: storeId })}`
      : null;
  const eventsKey =
    tab === "events"
      ? `/api/dashboard/events/page${query({ limit: PAGE, offset, status: incident, severity, category, store_id: storeId })}`
      : null;
  const { data: feed, mutate: mutateFeed } = useSWR(notifKey, (p: string) => apiFetch<NotificationFeed>(p));
  const { data: events, mutate: mutateEvents } = useSWR(eventsKey, (p: string) => apiFetch<EventPage>(p));

  function onFilter(setter: (v: string) => void) {
    return (v: string) => {
      setter(v);
      setOffset(0);
    };
  }

  async function run(action: () => Promise<unknown>) {
    setError(null);
    try {
      await action();
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) setError("Nemáte oprávnění k této akci.");
      else if (err instanceof ApiError && err.status === 404) setError("Položka už neexistuje.");
      else setError(err instanceof Error ? err.message : "Akce selhala.");
    } finally {
      mutateFeed();
      mutateEvents();
    }
  }

  const total = tab === "notifications" ? feed?.total ?? 0 : events?.total ?? 0;
  const select = "rounded-md border border-gray-300 px-2 py-1 text-sm";

  return (
    <AppShell>
      <div className="mb-4 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Notifikace a události</h1>
        <Link href="/notifications/preferences" className="text-sm font-medium text-brand-600 hover:underline">
          Nastavení upozornění
        </Link>
      </div>

      <div className="mb-4 flex gap-2">
        {(["notifications", "events"] as const).map((t) => (
          <button
            key={t}
            onClick={() => {
              setTab(t);
              setOffset(0);
            }}
            className={`rounded-lg px-3 py-1.5 text-sm font-medium ${tab === t ? "bg-brand-50 text-brand-700" : "text-gray-600 hover:bg-gray-50"}`}
          >
            {t === "notifications" ? "Moje notifikace" : "Všechny události"}
          </button>
        ))}
        {tab === "notifications" && (
          <button
            onClick={() => run(() => apiFetch("/api/notifications/read-all", { method: "POST" }))}
            className="ml-auto rounded-md border border-gray-300 px-3 py-1.5 text-sm hover:bg-gray-50"
          >
            Označit vše jako přečtené
          </button>
        )}
      </div>

      <div className="mb-4 flex flex-wrap gap-2">
        {tab === "notifications" && (
          <select className={select} value={read} onChange={(e) => onFilter(setRead)(e.target.value)} aria-label="Přečtení">
            <option value="all">Přečtené i nepřečtené</option>
            <option value="unread">Nepřečtené</option>
            <option value="read">Přečtené</option>
          </select>
        )}
        <select className={select} value={incident} onChange={(e) => onFilter(setIncident)(e.target.value)} aria-label="Stav incidentu">
          <option value="all">Otevřené i vyřešené</option>
          <option value="open">Otevřené incidenty</option>
          <option value="resolved">Vyřešené</option>
        </select>
        <select className={select} value={severity} onChange={(e) => onFilter(setSeverity)(e.target.value)} aria-label="Závažnost">
          <option value="">Všechny závažnosti</option>
          <option value="CRITICAL">CRITICAL</option>
          <option value="WARNING">WARNING</option>
          <option value="INFO">INFO</option>
        </select>
        <select className={select} value={category} onChange={(e) => onFilter(setCategory)(e.target.value)} aria-label="Kategorie">
          <option value="">Všechny kategorie</option>
          {Object.entries(CATEGORIES).map(([k, v]) => (
            <option key={k} value={k}>
              {v}
            </option>
          ))}
        </select>
        <select className={select} value={storeId} onChange={(e) => onFilter(setStoreId)(e.target.value)} aria-label="Prodejna">
          <option value="">Všechny prodejny</option>
          {stores?.map((s) => (
            <option key={s.id} value={s.id}>
              {s.name}
            </option>
          ))}
        </select>
      </div>

      {error && (
        <p role="alert" className="mb-3 text-sm text-red-600">
          {error}
        </p>
      )}

      <div className="space-y-2">
        {tab === "notifications" &&
          feed?.items.map((n) => (
            <div
              key={n.id}
              data-testid={`notification-${n.id}`}
              data-event-id={n.event?.id ?? ""}
              className={`rounded-lg border px-4 py-2.5 text-sm ${n.read_at ? "border-gray-200 bg-white" : "border-blue-200 bg-blue-50"}`}
            >
              <div className="flex flex-wrap items-center gap-2">
                {!n.read_at && <span className="rounded bg-blue-600 px-1.5 py-0.5 text-[11px] font-medium text-white">Nepřečteno</span>}
                <span className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${SEVERITY_STYLE[n.severity]}`}>{n.severity}</span>
                <span className="font-medium">{n.title}</span>
                {n.event && <IncidentBadge resolved={n.event.is_resolved} />}
                {n.event && <RetryBadge show={n.event.retry_exhausted && !n.event.is_resolved} />}
                <span className="ml-auto text-xs text-gray-400">{new Date(n.created_at).toLocaleString("cs-CZ")}</span>
              </div>
              {n.event && <p className="mt-1 text-gray-600">{n.event.message}</p>}
              <div className="mt-1.5 flex gap-2">
                {!n.read_at && (
                  <button
                    onClick={() => run(() => apiFetch(`/api/notifications/${n.id}/read`, { method: "POST" }))}
                    className="rounded border border-gray-300 px-2 py-0.5 text-xs hover:bg-gray-50"
                  >
                    Označit jako přečtené
                  </button>
                )}
                {n.event?.can_resolve && (
                  <button
                    onClick={() => run(() => apiFetch(`/api/dashboard/events/${n.event!.id}/resolve`, { method: "POST" }))}
                    className="rounded border border-green-600 px-2 py-0.5 text-xs text-green-700 hover:bg-green-50"
                  >
                    Vyřešit incident
                  </button>
                )}
              </div>
            </div>
          ))}
        {tab === "events" &&
          events?.items.map((e) => (
            <div key={e.id} data-testid={`event-${e.id}`} className="rounded-lg border border-gray-200 bg-white px-4 py-2.5 text-sm">
              <div className="flex flex-wrap items-center gap-2">
                <span className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${SEVERITY_STYLE[e.severity]}`}>{e.severity}</span>
                <span className="font-medium">{e.event_type}</span>
                {e.event_type === "UPDATE_RETRY_EXHAUSTED" ? (
                  <span className="rounded bg-gray-100 px-1.5 py-0.5 text-[11px] text-gray-600">Historická značka</span>
                ) : (
                  <IncidentBadge resolved={e.is_resolved} />
                )}
                <RetryBadge show={!!e.payload?.retry_exhausted && !e.is_resolved} />
                <span className="ml-auto text-xs text-gray-400">{new Date(e.timestamp).toLocaleString("cs-CZ")}</span>
              </div>
              <p className="mt-1 text-gray-600">{e.message}</p>
              {e.can_resolve && (
                <button
                  onClick={() => run(() => apiFetch(`/api/dashboard/events/${e.id}/resolve`, { method: "POST" }))}
                  className="mt-1.5 rounded border border-green-600 px-2 py-0.5 text-xs text-green-700 hover:bg-green-50"
                >
                  Vyřešit incident
                </button>
              )}
            </div>
          ))}
        {total === 0 && <p className="text-sm text-gray-400">Nic k zobrazení.</p>}
      </div>

      <div className="mt-4 flex items-center gap-3 text-sm">
        <button
          disabled={offset === 0}
          onClick={() => setOffset(Math.max(0, offset - PAGE))}
          className="rounded border border-gray-300 px-2 py-1 disabled:opacity-40"
        >
          ← Předchozí
        </button>
        <span className="text-gray-500">
          {total === 0 ? 0 : offset + 1}–{Math.min(offset + PAGE, total)} z {total}
        </span>
        <button
          disabled={offset + PAGE >= total}
          onClick={() => setOffset(offset + PAGE)}
          className="rounded border border-gray-300 px-2 py-1 disabled:opacity-40"
        >
          Další →
        </button>
      </div>
    </AppShell>
  );
}
