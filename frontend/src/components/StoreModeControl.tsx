"use client";

import { useState } from "react";
import useSWR, { mutate as globalMutate } from "swr";
import ConfirmDialog from "@/components/ConfirmDialog";
import { apiFetch } from "@/lib/api";
import { describeApiError, invalidateStoreCaches } from "@/lib/storeHelpers";
import { DISPATCH_MODES, DispatchMode, MODE_DESCRIPTIONS, MODE_LABELS, ModeBadge, SUMMARY_REFRESH_MS } from "@/lib/storeSummary";

interface ModePreview {
  store_id: string;
  dispatch_mode: DispatchMode;
  dispatch_mode_changed_at: string | null;
  catchup_pending: boolean;
  devices_total: number;
  devices_to_update: number;
  operations_to_cancel: number;
  operations_to_verify: number;
  can_change: boolean;
}

interface ModeChangeResult {
  changed: boolean;
  from: DispatchMode;
  to: DispatchMode;
  devices_to_update: number;
  operations_cancelled: number;
  operations_verifying: number;
  catchup_devices?: number;
}

const fetcher = (path: string) => apiFetch<ModePreview>(path);

function resultText(result: ModeChangeResult): string {
  if (!result.changed) return `Prodejna už je v režimu „${MODE_LABELS[result.to]}“.`;
  if (result.to === "LIVE") {
    return `Prodejna je v ostrém provozu. Aktualizuje se ${result.devices_to_update} cenovek — postupně, podle rozpočtů.`;
  }
  return `Prodejna je v režimu „${MODE_LABELS[result.to]}“. Zrušeno čekajících operací: ${result.operations_cancelled}, ` +
    `jen k doověření: ${result.operations_verifying}.`;
}

/**
 * 8A-2B-11: režim prodejny — odznak pro každého, přepínač jen pro správce (o právu rozhoduje backend:
 * `can_change`). Přepnutí vždy přes potvrzovací dialog s čísly z GET /api/stores/{id}/dispatch-mode
 * (kolik cenovek se po přepnutí na ostrý provoz aktualizuje, kolik operací se zruší). Žádný optimistic update.
 */
export default function StoreModeControl({ storeId }: { storeId: string }) {
  const key = `/api/stores/${storeId}/dispatch-mode`;
  const { data, error } = useSWR(key, fetcher, { refreshInterval: SUMMARY_REFRESH_MS, shouldRetryOnError: false });
  const [target, setTarget] = useState<DispatchMode | null>(null);
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  if (error) {
    return <p role="alert" className="mb-6 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">Režim prodejny se nepodařilo načíst.</p>;
  }
  if (!data) return null;

  async function confirm() {
    if (!target) return;
    setBusy(true);
    setDialogError(null);
    try {
      const result = await apiFetch<ModeChangeResult>(key, {
        method: "PUT", body: JSON.stringify({ mode: target, reason: reason.trim() || null }),
      });
      setNotice(resultText(result));
      setTarget(null);
      setReason("");
      globalMutate(key);
      globalMutate(`/api/stores/${storeId}/summary`);
      invalidateStoreCaches(storeId);
    } catch (e) {
      setDialogError(describeApiError(e, "Přepnutí režimu selhalo"));
    } finally {
      setBusy(false);
    }
  }

  return (
    <section data-testid="store-mode" aria-label="Režim prodejny" className="mb-6 rounded-xl border border-gray-200 bg-white p-4">
      <div className="flex flex-wrap items-center gap-3">
        <h2 className="text-sm font-semibold text-gray-700">Režim prodejny</h2>
        <ModeBadge mode={data.dispatch_mode} />
        <span className="text-sm text-gray-600">{MODE_DESCRIPTIONS[data.dispatch_mode]}</span>
        {data.dispatch_mode_changed_at && (
          <span className="text-xs text-gray-400">od {new Date(data.dispatch_mode_changed_at).toLocaleString("cs-CZ")}</span>
        )}
      </div>
      {data.dispatch_mode !== "LIVE" && (
        <p className="mt-2 text-sm text-gray-600" data-testid="store-mode-pending">
          Připraveno k odeslání po přepnutí na ostrý provoz: <span className="font-medium text-gray-900">{data.devices_to_update}</span>{" "}
          z {data.devices_total} cenovek.
        </p>
      )}
      {data.dispatch_mode === "LIVE" && data.catchup_pending && (
        <p className="mt-2 text-sm text-gray-600">Probíhá dorovnání po návratu do ostrého provozu (zbývá {data.devices_to_update} cenovek).</p>
      )}
      {notice && <p role="status" className="mt-3 rounded-md bg-green-50 px-3 py-2 text-sm text-green-700">{notice}</p>}
      {data.can_change && (
        <div className="mt-3 flex flex-wrap gap-2" role="group" aria-label="Přepnout režim prodejny">
          {DISPATCH_MODES.filter((mode) => mode !== data.dispatch_mode).map((mode) => (
            <button
              key={mode}
              type="button"
              data-testid={`store-mode-switch-${mode}`}
              onClick={() => {
                setNotice(null);
                setDialogError(null);
                setTarget(mode);
              }}
              className="rounded-lg border border-gray-300 px-3 py-1.5 text-sm text-gray-700 hover:bg-gray-50"
            >
              Přepnout na: {MODE_LABELS[mode]}
            </button>
          ))}
        </div>
      )}

      <ConfirmDialog
        open={target !== null}
        title={target ? `Přepnout prodejnu do režimu „${MODE_LABELS[target]}“?` : ""}
        confirmLabel="Ano, přepnout"
        submittingLabel="Přepínám…"
        submitting={busy}
        error={dialogError}
        onConfirm={confirm}
        onCancel={() => setTarget(null)}
      >
        {target === "LIVE" ? (
          <>
            <p data-testid="store-mode-confirm-count">
              Po přepnutí se aktualizuje <strong>{data.devices_to_update}</strong> z {data.devices_total} cenovek.
            </p>
            <p>Na každou cenovku půjde jen poslední připravený obsah. Odesílá se postupně (náběh a rozpočty), ne naráz.</p>
          </>
        ) : (
          <>
            <p data-testid="store-mode-confirm-count">
              Na cenovky přestane cokoliv odcházet: <strong>{data.operations_to_cancel}</strong> čekajících operací se zruší,{" "}
              {data.operations_to_verify} už odeslaných se jen doověří.
            </p>
            <p>{target ? MODE_DESCRIPTIONS[target] : ""} Příkazy operátora (identifikace, ruční aktualizace) budou odmítnuty.</p>
          </>
        )}
        <label className="block text-xs text-gray-500">
          Důvod (volitelné, uloží se do auditu)
          <input
            value={reason}
            maxLength={200}
            onChange={(e) => setReason(e.target.value)}
            className="mt-1 w-full rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-800"
          />
        </label>
      </ConfirmDialog>
    </section>
  );
}
