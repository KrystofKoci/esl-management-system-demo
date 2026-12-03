"use client";

interface ConfirmScheduleDialogProps {
  open: boolean;
  name: string;
  startsAtLabel: string;
  endsAtLabel: string;
  storeCount: number;
  productCount: number;
  submitting: boolean;
  error?: string | null;
  onConfirm: () => void;
  onCancel: () => void;
}

/**
 * PROMO-3A6C-FIX: dvoufázové potvrzení před POST .../schedule.
 *
 * Schedule je finální, nevratný přechod DRAFT -> immutable SCHEDULED (viz
 * PROMO-3A6B-FIX: po úspěšném schedule už PATCH pro žádné pole neprojde) —
 * první kliknutí na "Naplánovat" proto NESMÍ samo o sobě zavolat API, jen
 * otevře tento dialog. Teprve jeho vlastní potvrzovací tlačítko volá
 * skutečný schedule endpoint.
 *
 * Vlastní lehký overlay, ŽÁDNÁ modal/dialog knihovna — v projektu žádná
 * neexistuje (viz PROMO-3A6 read-only audit), destruktivní akce dosud řešil
 * jen `window.confirm()`. Tady je to záměrně vlastní panel místo
 * `window.confirm()` (zadání), protože potřebujeme zobrazit strukturované
 * shrnutí, ne jen jednu větu.
 *
 * Sdíleno mezi wizardem (`campaigns/new/page.tsx`, krok 6) a Campaign
 * detailem (`campaigns/[id]/page.tsx`) — JEDNA implementace, aby obě místa
 * měla stejné UX, ne dvě kopie.
 */
export default function ConfirmScheduleDialog({
  open, name, startsAtLabel, endsAtLabel, storeCount, productCount, submitting, error, onConfirm, onCancel,
}: ConfirmScheduleDialogProps) {
  if (!open) return null;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/40 px-4">
      <div role="dialog" aria-modal="true" aria-labelledby="confirm-schedule-title" className="w-full max-w-md rounded-xl bg-white p-6 shadow-lg">
        <h2 id="confirm-schedule-title" className="mb-3 text-base font-semibold text-gray-800">Naplánovat kampaň?</h2>
        <dl className="mb-4 grid grid-cols-2 gap-y-1 text-sm">
          <dt className="text-gray-500">Název</dt>
          <dd className="text-gray-800">{name}</dd>
          <dt className="text-gray-500">Od</dt>
          <dd className="text-gray-800">{startsAtLabel}</dd>
          <dt className="text-gray-500">Do</dt>
          <dd className="text-gray-800">{endsAtLabel}</dd>
          <dt className="text-gray-500">Prodejny</dt>
          <dd className="text-gray-800">{storeCount}</dd>
          <dt className="text-gray-500">Produkty</dt>
          <dd className="text-gray-800">{productCount}</dd>
        </dl>
        <p className="mb-4 rounded-md bg-amber-50 px-3 py-2 text-xs font-medium text-amber-700">
          Po naplánování již nebude možné kampaň upravovat. Pokud budete chtít údaje změnit, bude nutné kampaň zrušit
          a vytvořit nebo naklonovat nový koncept.
        </p>
        {error && <p role="alert" className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{error}</p>}
        <div className="flex justify-end gap-2">
          <button
            onClick={onCancel}
            disabled={submitting}
            className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50 disabled:opacity-40"
          >
            Zpět
          </button>
          <button
            onClick={onConfirm}
            disabled={submitting}
            className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
          >
            {submitting ? "Plánuji…" : "Ano, naplánovat kampaň"}
          </button>
        </div>
      </div>
    </div>
  );
}
