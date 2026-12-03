"use client";

import { useEffect, useState } from "react";
import useSWR from "swr";
import { apiFetchBlob } from "@/lib/api";

type Variant = "canonical" | "panel";

const VARIANT_LABELS: Record<Variant, string> = { canonical: "Kanonický render", panel: "Panel (paleta displeje)" };

// 8A-2B-10: náhled AKTUÁLNÍHO cílového obsahu cenovky z ArtifactStore (GET /api/esl/{id}/preview).
// Obraz jde přes autorizovaný fetch (Bearer token) do object URL — <img src> hlavičku poslat neumí.
// `refreshKey` = cokoliv, co se změní s novým obsahem (cena, stav synchronizace): vynutí nové načtení.
export default function ArtifactPreview({ deviceId, refreshKey }: { deviceId: string; refreshKey?: string }) {
  const [variant, setVariant] = useState<Variant>("canonical");
  const { data: blob, error, isLoading } = useSWR(
    deviceId ? [`/api/esl/${deviceId}/preview?variant=${variant}`, refreshKey ?? ""] : null,
    ([path]) => apiFetchBlob(path),
    { refreshInterval: 30000 },
  );
  const [url, setUrl] = useState<string | null>(null);

  useEffect(() => {
    if (!blob) {
      setUrl(null);
      return;
    }
    const objectUrl = URL.createObjectURL(blob);
    setUrl(objectUrl);
    return () => URL.revokeObjectURL(objectUrl);
  }, [blob]);

  return (
    <div className="rounded-xl border border-gray-200 bg-white p-5" data-testid="esl-artifact-preview">
      <div className="mb-3 flex items-center justify-between gap-2">
        <h2 className="text-sm font-semibold text-gray-700">Náhled cílového obsahu</h2>
        <div className="flex gap-1" role="group" aria-label="Varianta náhledu">
          {(Object.keys(VARIANT_LABELS) as Variant[]).map((key) => (
            <button
              key={key}
              type="button"
              onClick={() => setVariant(key)}
              aria-pressed={variant === key}
              className={`rounded-md border px-2 py-1 text-xs ${
                variant === key ? "border-brand-500 bg-brand-50 text-brand-700" : "border-gray-300 bg-white text-gray-600 hover:bg-gray-100"
              }`}
            >
              {VARIANT_LABELS[key]}
            </button>
          ))}
        </div>
      </div>
      {error ? (
        <div className="flex h-32 items-center justify-center rounded-lg border border-dashed border-red-300 bg-red-50 px-3 text-center text-xs text-red-600">
          Náhled se nepodařilo načíst
        </div>
      ) : url ? (
        // eslint-disable-next-line @next/next/no-img-element
        <img src={url} alt="Cílový obsah cenovky" data-testid="esl-artifact-preview-image" className="w-full rounded-lg border border-gray-200 [image-rendering:pixelated]" />
      ) : (
        <div className="flex h-32 items-center justify-center rounded-lg border border-dashed border-gray-300 text-xs text-gray-400">
          {isLoading ? "Načítám náhled…" : "Obsah zatím nebyl vyrenderován"}
        </div>
      )}
    </div>
  );
}
