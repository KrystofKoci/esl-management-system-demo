"use client";

import { useParams } from "next/navigation";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import StatusBadge from "@/components/StatusBadge";
import ArtifactPreview from "@/components/ArtifactPreview";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";
import { ESLDevice, DeviceTimelineResponse } from "@/types";
import { useState } from "react";

const deviceFetcher = (path: string) => apiFetch<ESLDevice>(path);
const timelineFetcher = (path: string) => apiFetch<DeviceTimelineResponse>(path);

const TIMELINE_SEVERITY_COLORS: Record<string, string> = {
  INFO: "bg-blue-100 text-blue-700",
  WARNING: "bg-amber-100 text-amber-700",
  CRITICAL: "bg-red-100 text-red-700",
};

const TIMELINE_SOURCE_LABELS: Record<string, string> = {
  SYSTEM_EVENT: "Systémová událost",
  AUDIT_LOG: "Audit log",
};

function formatTimelineTimestamp(iso: string): string {
  try {
    return new Date(iso).toLocaleString("cs-CZ");
  } catch {
    return iso;
  }
}

// desired_price/actual_price jsou v API typované jako float | null (viz
// schemas/esl.py, SQLAlchemy Float sloupce) — v JSON tedy dorazí jako číslo,
// ne string. `Number(...)` + malá tolerance je přesto bezpečnější než holé
// `===`: chrání proti drobné plovoucí-desetinné nepřesnosti (např. 83.7 vs.
// 83.70000000000001) i proti hypotetické string reprezentaci, aniž by šlo
// o zbytečnou abstrakci.
function pricesMatch(desired: number | null, actual: number | null): boolean | null {
  if (desired == null || actual == null) return null;
  return Math.abs(Number(desired) - Number(actual)) < 0.005;
}

// sync_status je uložený příznak z posledního update/reconciliation pokusu,
// NE živě dopočítaný z aktuálních cen (viz esl_update_service.py) — OUT_OF_SYNC
// proto může nastat i s číselně shodnými desired/actual (např. po OFFLINE ->
// selhaný update -> návrat ONLINE, kdy ještě neproběhl nový nezávislý
// readback). Tato funkce jen VOLÍ SPRÁVNÝ TEXT, nic nepočítá/nemění.
function outOfSyncMessage(device: ESLDevice): string {
  if (device.status === "OFFLINE") {
    return "Zařízení je offline; synchronizaci nelze aktuálně potvrdit. Po návratu online bude stav ověřen readbackem.";
  }

  const match = pricesMatch(device.desired_price, device.actual_price);

  if (match === null) {
    return "Synchronizace zatím nebyla nezávisle potvrzena (desired nebo actual cena není známá). Klikněte na „Vynutit readback“ pro nové ověření.";
  }

  if (match) {
    return "Hodnoty desired a actual se shodují, ale synchronizace zatím nebyla nezávisle potvrzena. Poslední aktualizace mohla selhat nebo zařízení ještě čeká na čerstvý readback. Klikněte na „Vynutit readback“ pro nové ověření.";
  }

  return "Desired a actual se neshodují. Příkaz mohl být přijat, ale zařízení ještě nepotvrdilo shodný obsah (EPD refresh v běhu) — nebo update selhal. Klikněte na „Vynutit readback“ pro čerstvé ověření.";
}

interface VirtualDisplay {
  battery_percentage: number;
  signal_strength: number;
  online: boolean;
  last_seen: string;
  pending_price: number | null;
  confirmed_price: number | null;
  confirmed_image_base64: string | null;
  in_sync: boolean;
}

const simFetcher = (path: string) => apiFetch<{ hardware_id: string; display: VirtualDisplay | null }>(path);

export default function ESLDetailPage() {
  const params = useParams<{ id: string }>();
  const { data: device, error: deviceError, mutate: mutateDevice } = useSWR(
    `/api/esl/${params.id}`, deviceFetcher, { shouldRetryOnError: false }
  );
  const { data: sim, error: simError, mutate: mutateSim } = useSWR(
    // SEC-SIM-1: náhled jen když ho server povolí (v production endpoint neexistuje).
    device?.simulator_available ? `/api/esl/${params.id}/simulator` : null,
    simFetcher,
    { refreshInterval: 5000, shouldRetryOnError: false }
  );
  const [busy, setBusy] = useState<string | null>(null);
  const [timelineLimit, setTimelineLimit] = useState(20);
  // RBAC (A6): VIEWER (READ_ONLY) nemá ESL_UPDATE/ESL_ASSIGN — backend by
  // request stejně zamítl 403, tohle jen skrývá akce, které by neprošly.
  const { isReadOnly } = useCurrentUser();
  const { data: timeline, error: timelineError } = useSWR(
    `/api/esl/${params.id}/timeline?limit=${timelineLimit}&offset=0`,
    timelineFetcher,
    { shouldRetryOnError: false }
  );

  async function runAction(action: string) {
    setBusy(action);
    try {
      await apiFetch(`/api/esl/${params.id}/${action}`, { method: "POST" });
      mutateDevice();
      mutateSim();
    } catch (err) {
      alert(err instanceof Error ? err.message : "Akce selhala");
    } finally {
      setBusy(null);
    }
  }

  async function handleUnassign() {
    if (!confirm("Opravdu odpojit produkt od tohoto ESL?")) return;
    await runAction("unassign");
  }

  if (deviceError) {
    return (
      <AppShell>
        <p className="text-sm text-red-600">{deviceError.message}</p>
      </AppShell>
    );
  }

  if (!device) {
    return (
      <AppShell>
        <p className="text-sm text-gray-400">Načítám…</p>
      </AppShell>
    );
  }

  const pendingConfirmedMismatch =
    sim?.display && sim.display.pending_price !== null && sim.display.pending_price !== sim.display.confirmed_price;

  return (
    <AppShell>
      <h1 className="mb-1 text-lg font-semibold">{device.hardware_id}</h1>
      <p className="mb-6 text-sm text-gray-500">{device.manufacturer} · {device.model} · adapter: {device.adapter_type}</p>

      <div className="grid grid-cols-3 gap-6">
        <div className="col-span-2 space-y-4">
          <div className="rounded-xl border border-gray-200 bg-white p-5">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Stav zařízení</h2>
            <dl className="grid grid-cols-2 gap-y-2 text-sm">
              <dt className="text-gray-500">Prodejna</dt>
              <dd data-testid="esl-store">{device.store_name || "—"}</dd>
              <dt className="text-gray-500">Produkt</dt>
              <dd data-testid="esl-product">{device.product_name || "—"}</dd>
              <dt className="text-gray-500">Lokace</dt>
              <dd data-testid="esl-location">{device.location_path || "—"}</dd>
              <dt className="text-gray-500">Šablona (poslední render)</dt>
              <dd>
                <span data-testid="esl-render-template">
                  {device.render_template_name
                    ? `${device.render_template_name} v${device.render_template_version} (${device.render_template_role})`
                    : "—"}
                </span>{" "}
                <span data-testid="esl-template-mode" className="text-xs text-gray-500">{device.template_mode ?? ""}</span>
              </dd>
              <dt className="text-gray-500">Status</dt>
              <dd><StatusBadge status={device.status} /></dd>
              <dt className="text-gray-500">Baterie</dt>
              <dd>{device.battery_percentage != null ? `${device.battery_percentage} %` : "—"}</dd>
              <dt className="text-gray-500">Sync status</dt>
              <dd data-testid="esl-sync-status"><StatusBadge status={device.sync_status} /></dd>
              <dt className="text-gray-500">Desired price (záměr)</dt>
              <dd data-testid="esl-desired-price">{device.desired_price != null ? device.desired_price.toFixed(2) : "—"}</dd>
              <dt className="text-gray-500">Actual price (potvrzeno readbackem)</dt>
              <dd data-testid="esl-actual-price" className={device.sync_status === "OUT_OF_SYNC" ? "font-medium text-amber-600" : ""}>
                {device.actual_price != null ? device.actual_price.toFixed(2) : "— (zatím nepotvrzeno)"}
              </dd>
            </dl>

            {device.sync_status === "OUT_OF_SYNC" && (
              <p className="mt-3 rounded-md bg-amber-50 px-3 py-2 text-xs text-amber-700">
                {outOfSyncMessage(device)}
              </p>
            )}
          </div>

          {sim?.display && (
            <div className="rounded-xl border border-gray-200 bg-white p-5">
              <h2 className="mb-3 text-sm font-semibold text-gray-700">Pending vs. Confirmed (simulátor, interní pohled)</h2>
              <dl className="grid grid-cols-2 gap-y-2 text-sm">
                <dt className="text-gray-500">Pending (odesláno, nepotvrzeno)</dt>
                <dd className={pendingConfirmedMismatch ? "font-medium text-amber-600" : ""}>
                  {sim.display.pending_price != null ? sim.display.pending_price.toFixed(2) : "—"}
                </dd>
                <dt className="text-gray-500">Confirmed (potvrzeno readbackem)</dt>
                <dd data-testid="sim-confirmed-price">{sim.display.confirmed_price != null ? sim.display.confirmed_price.toFixed(2) : "—"}</dd>
                <dt className="text-gray-500">RSSI</dt>
                <dd>{sim.display.signal_strength} dBm</dd>
              </dl>
            </div>
          )}

          {!isReadOnly && (
            <div className="flex flex-wrap gap-2">
              <button
                onClick={() => runAction("update")}
                disabled={busy !== null}
                className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
              >
                {busy === "update" ? "…" : "Aktualizovat displej"}
              </button>
              <button
                onClick={() => runAction("refresh-status")}
                disabled={busy !== null}
                className="rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
              >
                {busy === "refresh-status" ? "…" : "Vynutit readback (refresh status)"}
              </button>
              <button
                onClick={() => runAction("identify")}
                disabled={busy !== null}
                className="rounded-lg border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-40"
              >
                Identifikovat (blikat)
              </button>
              {device.assigned_product_id && (
                <button
                  onClick={handleUnassign}
                  disabled={busy !== null}
                  className="rounded-lg border border-red-300 px-4 py-2 text-sm font-medium text-red-600 hover:bg-red-50 disabled:opacity-40"
                >
                  Odpojit produkt
                </button>
              )}
            </div>
          )}

          {/* SEC-SIM-1: ne podle !isReadOnly — server-side can_simulate (tenant + ESL_UPDATE +
              store scope + simulator adapter + ne-production). Autoritativní je API, UI jen skrývá. */}
          {device.can_simulate && (
            <div className="rounded-xl border border-dashed border-gray-300 bg-gray-50 p-4">
              <h3 className="mb-2 text-xs font-semibold uppercase text-gray-500">Simulace scénářů (testovací)</h3>
              <div className="flex flex-wrap gap-2">
                <button onClick={() => runAction("simulate-offline")} disabled={busy !== null} className="rounded-md border border-gray-300 bg-white px-3 py-1.5 text-xs hover:bg-gray-100">
                  Simulovat offline
                </button>
                <button onClick={() => runAction("simulate-online")} disabled={busy !== null} className="rounded-md border border-gray-300 bg-white px-3 py-1.5 text-xs hover:bg-gray-100">
                  Simulovat online
                </button>
                <button onClick={() => runAction("simulate-low-battery")} disabled={busy !== null} className="rounded-md border border-gray-300 bg-white px-3 py-1.5 text-xs hover:bg-gray-100">
                  Simulovat nízkou baterii
                </button>
                <button onClick={() => runAction("simulate-update-failure")} disabled={busy !== null} className="rounded-md border border-gray-300 bg-white px-3 py-1.5 text-xs hover:bg-gray-100">
                  Vynutit selhání příští aktualizace
                </button>
              </div>
            </div>
          )}
        </div>

        <div className="rounded-xl border border-gray-200 bg-white p-5">
          <h2 className="mb-3 text-sm font-semibold text-gray-700">Náhled displeje (potvrzený obsah)</h2>
          {simError ? (
            <div className="flex h-32 items-center justify-center rounded-lg border border-dashed border-red-300 bg-red-50 px-3 text-center text-xs text-red-600">
              {simError.message}
            </div>
          ) : sim?.display?.confirmed_image_base64 ? (
            <img
              src={`data:image/png;base64,${sim.display.confirmed_image_base64}`}
              alt="ESL displej"
              className="w-full rounded-lg border border-gray-200"
            />
          ) : (
            <div className="flex h-32 items-center justify-center rounded-lg border border-dashed border-gray-300 text-xs text-gray-400">
              Zatím nebyl potvrzen žádný obsah
            </div>
          )}
        </div>
      </div>

      <div className="mt-6 max-w-md">
        <ArtifactPreview deviceId={device.id} refreshKey={`${device.desired_version ?? 0}:${device.desired_fingerprint ?? ""}`} />
      </div>

      <div className="mt-6 rounded-xl border border-gray-200 bg-white p-5">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold text-gray-700">Historie zařízení / Timeline</h2>
          {timeline && <span className="text-xs text-gray-400">{timeline.items.length} z {timeline.total}</span>}
        </div>

        {timelineError ? (
          <p className="text-sm text-red-600">{timelineError.message}</p>
        ) : !timeline ? (
          <p className="text-sm text-gray-400">Načítám…</p>
        ) : timeline.items.length === 0 ? (
          <p className="text-sm text-gray-400">Zatím žádná historie.</p>
        ) : (
          <ul className="space-y-2">
            {timeline.items.map((item) => (
              <li key={item.id} className="flex gap-3 rounded-lg border border-gray-100 px-3 py-2 text-sm">
                <span
                  className={`mt-0.5 inline-block h-fit shrink-0 rounded-full px-2 py-0.5 text-[10px] font-medium ${TIMELINE_SEVERITY_COLORS[item.severity] || "bg-gray-100 text-gray-600"}`}
                >
                  {item.severity}
                </span>
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-baseline justify-between gap-x-3">
                    <span className="font-medium text-gray-800">{item.title}</span>
                    <span className="shrink-0 text-xs text-gray-400">{formatTimelineTimestamp(item.timestamp)}</span>
                  </div>
                  <p className="mt-0.5 truncate text-xs text-gray-500" title={item.message}>{item.message}</p>
                  <div className="mt-1 flex flex-wrap gap-2 text-[10px] text-gray-400">
                    <span>{TIMELINE_SOURCE_LABELS[item.source] || item.source}</span>
                    {item.status && <span>· stav: {item.status}</span>}
                    {item.attempt != null && <span>· pokus #{item.attempt}</span>}
                    {item.is_resolved === true && <span>· vyřešeno</span>}
                    {item.is_resolved === false && <span>· aktivní</span>}
                    {item.actor && (
                      <span className={item.actor.type === "SYSTEM" ? "" : "font-medium text-gray-500"}>
                        · Provedl: {item.actor.display_name}
                      </span>
                    )}
                  </div>
                </div>
              </li>
            ))}
          </ul>
        )}

        {timeline && timeline.items.length < timeline.total && (
          <button
            onClick={() => setTimelineLimit((n) => Math.min(n + 20, 200)) /* SEC-PROD-4: API max 200 */}
            className="mt-3 rounded-lg border border-gray-300 px-3 py-1.5 text-xs font-medium text-gray-700 hover:bg-gray-50"
          >
            Zobrazit starší
          </button>
        )}
      </div>
    </AppShell>
  );
}
