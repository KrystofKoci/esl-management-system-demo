"use client";

// NOTIFY-2: zvonek s počtem NEPŘEČTENÝCH notifikací (per-user read stav). Nepřečteno ≠ otevřený
// incident — stav incidentu (otevřený / vyřešený) se zobrazuje zvlášť u každé položky.
import Link from "next/link";
import { useState } from "react";
import useSWR from "swr";
import { apiFetch } from "@/lib/api";
import { NotificationFeed } from "@/types";

const countFetcher = (path: string) => apiFetch<{ unread: number }>(path);
const feedFetcher = (path: string) => apiFetch<NotificationFeed>(path);

export default function NotificationBell() {
  const [open, setOpen] = useState(false);
  const { data: count, mutate: mutateCount } = useSWR("/api/notifications/unread-count", countFetcher, {
    refreshInterval: 30000,
  });
  const { data: feed, mutate: mutateFeed } = useSWR(open ? "/api/notifications?limit=5" : null, feedFetcher);
  const unread = count?.unread ?? 0;

  async function markRead(id: string) {
    await apiFetch(`/api/notifications/${id}/read`, { method: "POST" }).catch(() => undefined);
    mutateFeed();
    mutateCount();
  }

  return (
    <div className="relative px-3 pt-3">
      <button
        onClick={() => setOpen((v) => !v)}
        className="flex w-full items-center justify-between rounded-lg px-3 py-2 text-sm font-medium text-gray-600 hover:bg-gray-50"
        aria-label={`Notifikace, nepřečtené: ${unread}`}
        // E2E-2: data-unread existuje až po načtení počtu ze serveru (žádné falešné 0 před fetch).
        data-testid="notification-unread-count"
        data-unread={count ? count.unread : undefined}
      >
        <span>🔔 Notifikace</span>
        {unread > 0 && (
          <span className="rounded-full bg-red-600 px-2 py-0.5 text-xs font-semibold text-white">{unread > 99 ? "99+" : unread}</span>
        )}
      </button>
      {open && (
        <div className="absolute left-3 right-3 z-20 mt-1 rounded-lg border border-gray-200 bg-white p-2 shadow-lg">
          {!feed && <p className="px-2 py-1 text-xs text-gray-400">Načítám…</p>}
          {feed?.items.length === 0 && <p className="px-2 py-1 text-xs text-gray-400">Žádné notifikace.</p>}
          {feed?.items.map((n) => (
            <button
              key={n.id}
              onClick={() => markRead(n.id)}
              className={`mb-1 block w-full rounded px-2 py-1.5 text-left text-xs hover:bg-gray-50 ${n.read_at ? "text-gray-500" : "font-semibold text-gray-800"}`}
            >
              {!n.read_at && <span className="mr-1 inline-block h-2 w-2 rounded-full bg-blue-600" aria-label="nepřečteno" />}
              {n.title}
              {n.event && (
                <span className={`ml-1 ${n.event.is_resolved ? "text-green-700" : "text-red-700"}`}>
                  · {n.event.is_resolved ? "vyřešeno" : "otevřený incident"}
                </span>
              )}
            </button>
          ))}
          <Link href="/notifications" className="block px-2 pt-1 text-xs font-medium text-brand-600 hover:underline">
            Všechny notifikace a události →
          </Link>
        </div>
      )}
    </div>
  );
}
