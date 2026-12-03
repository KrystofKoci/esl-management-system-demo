"use client";

interface ConfirmDialogProps {
  open: boolean;
  title: string;
  children: React.ReactNode;
  confirmLabel: string;
  submittingLabel?: string;
  submitting: boolean;
  error?: string | null;
  /** Volitelný obsah pod chybou (např. bezpečná alternativa po 409). */
  footer?: React.ReactNode;
  onConfirm: () => void;
  onCancel: () => void;
}

/**
 * STORE-UI-2: obecné potvrzení destruktivní akce (DELETE Store/Location).
 * Stejný lehký overlay jako `ConfirmScheduleDialog` — v projektu není žádná
 * modal knihovna. První kliknutí na "Smazat" NIKDY nevolá API, jen otevře
 * tento dialog; při chybě (např. 409) zůstává dialog otevřený s hláškou
 * a nic se lokálně neodstraní.
 */
export default function ConfirmDialog({
  open, title, children, confirmLabel, submittingLabel, submitting, error, footer, onConfirm, onCancel,
}: ConfirmDialogProps) {
  if (!open) return null;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/40 px-4">
      <div role="dialog" aria-modal="true" className="w-full max-w-md rounded-xl bg-white p-6 shadow-lg">
        <h2 className="mb-3 text-base font-semibold text-gray-800">{title}</h2>
        <div className="mb-4 space-y-2 text-sm text-gray-600">{children}</div>
        {error && <p role="alert" className="mb-4 rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{error}</p>}
        {footer}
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
            className="rounded-lg bg-red-600 px-4 py-2 text-sm font-medium text-white hover:bg-red-700 disabled:opacity-40"
          >
            {submitting ? submittingLabel ?? "Probíhá…" : confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
}
