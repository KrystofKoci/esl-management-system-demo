"use client";

import { useId } from "react";
import { STORE_LIMITS, StoreFormValues } from "@/lib/storeHelpers";

interface StoreFormProps {
  values: StoreFormValues;
  onChange: (values: StoreFormValues) => void;
  /** is_active se edituje jen na detailu — StoreCreate ho nepřijímá. */
  showIsActive: boolean;
  submitting: boolean;
  submitLabel: string;
  error?: string | null;
  onSubmit: () => void;
  onCancel: () => void;
}

const TEXT_FIELDS: {
  key: "name" | "external_id" | "address" | "city" | "region" | "postal_code"; label: string; required?: boolean;
}[] = [
  { key: "name", label: "Název", required: true },
  { key: "external_id", label: "Externí ID (ERP)" },
  { key: "address", label: "Adresa" },
  { key: "city", label: "Město" },
  // 8A-2B-11 (příprava z review 9B): volitelný region pro seskupení dashboardu; prázdné = „Nezařazeno“.
  { key: "region", label: "Region (kraj / oblast, volitelné)" },
  { key: "postal_code", label: "PSČ" },
];

/**
 * STORE-UI-2: sdílený formulář prodejny pro create (/stores) i edit
 * (/stores/{id}). Jen kontrolované inputy — převod na payload a validace
 * dělá `formToPayload` (src/lib/storeHelpers.ts), backend zůstává autoritou.
 */
export default function StoreForm({
  values, onChange, showIsActive, submitting, submitLabel, error, onSubmit, onCancel,
}: StoreFormProps) {
  // E2E-2: explicitní id + htmlFor (getByLabel), unikátní i při více formulářích na stránce.
  const uid = useId();
  const fid = (key: string) => `store-${key}-${uid}`;

  function set<K extends keyof StoreFormValues>(key: K, value: StoreFormValues[K]) {
    onChange({ ...values, [key]: value });
  }

  return (
    <form
      onSubmit={(e) => {
        e.preventDefault();
        onSubmit();
      }}
      className="rounded-xl border border-gray-200 bg-white p-4"
    >
      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        {TEXT_FIELDS.map((f) => (
          <div key={f.key} className="block text-sm">
            <label htmlFor={fid(f.key)} className="mb-1 block text-xs font-medium text-gray-500">
              {f.label}
              {f.required && " *"}
            </label>
            <input
              id={fid(f.key)}
              value={values[f.key]}
              maxLength={STORE_LIMITS[f.key]}
              onChange={(e) => set(f.key, e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
        ))}
        <div className="grid grid-cols-2 gap-3 md:col-span-2">
          <div className="block text-sm">
            <label htmlFor={fid("gps_lat")} className="mb-1 block text-xs font-medium text-gray-500">GPS šířka (lat, -90 až 90)</label>
            <input
              id={fid("gps_lat")}
              inputMode="decimal"
              value={values.gps_lat}
              placeholder="např. 50.0875"
              onChange={(e) => set("gps_lat", e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <div className="block text-sm">
            <label htmlFor={fid("gps_lng")} className="mb-1 block text-xs font-medium text-gray-500">GPS délka (lng, -180 až 180)</label>
            <input
              id={fid("gps_lng")}
              inputMode="decimal"
              value={values.gps_lng}
              placeholder="např. 14.4213"
              onChange={(e) => set("gps_lng", e.target.value)}
              className="w-full rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
          </div>
          <p className="col-span-2 text-xs text-gray-400">
            Prázdné pole Externí ID nebo GPS hodnotu na backendu vymaže (uloží se jako prázdná hodnota).
          </p>
        </div>
        {showIsActive && (
          <label htmlFor={fid("is_active")} className="flex items-center gap-2 text-sm md:col-span-2">
            <input
              id={fid("is_active")}
              type="checkbox"
              checked={values.is_active}
              onChange={(e) => set("is_active", e.target.checked)}
            />
            Prodejna je aktivní
          </label>
        )}
      </div>

      {error && <p className="mt-3 whitespace-pre-line rounded-md bg-red-50 px-3 py-2 text-sm text-red-600">{error}</p>}

      <div className="mt-4 flex justify-end gap-2">
        <button
          type="button"
          onClick={onCancel}
          disabled={submitting}
          className="rounded-lg border border-gray-300 px-4 py-2 text-sm text-gray-600 hover:bg-gray-50 disabled:opacity-40"
        >
          Zrušit
        </button>
        <button
          type="submit"
          disabled={submitting}
          className="rounded-lg bg-brand-500 px-4 py-2 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
        >
          {submitting ? "Ukládám…" : submitLabel}
        </button>
      </div>
    </form>
  );
}
