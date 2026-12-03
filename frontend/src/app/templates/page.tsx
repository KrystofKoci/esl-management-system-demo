"use client";

import { useRef, useState } from "react";
import useSWR from "swr";
import AppShell from "@/components/AppShell";
import { apiFetch } from "@/lib/api";
import { useCurrentUser } from "@/lib/useCurrentUser";

interface TemplateSummary {
  id: string;
  name: string;
  display_width: number;
  display_height: number;
}

interface Element {
  id: string;
  type: string;
  x: number;
  y: number;
  width: number;
  height: number;
  font: string;
  size: number;
  alignment: string;
  data_binding: string | null;
  visibility_condition: string | null;
  static_text: string | null;
}

const BINDING_OPTIONS = [
  { type: "PRODUCT_NAME", label: "Název produktu", binding: "PRODUCT_NAME" },
  { type: "PRICE", label: "Cena", binding: "PRICE" },
  { type: "UNIT_PRICE", label: "Jednotková cena", binding: "UNIT_PRICE" },
  { type: "PROMOTION_PRICE", label: "Akční cena", binding: "PROMOTION_PRICE" },
  { type: "ORIGINAL_PRICE", label: "Původní cena (při slevě)", binding: "ORIGINAL_PRICE" },
  { type: "DISCOUNT_PERCENT", label: "Sleva v %", binding: "DISCOUNT_PERCENT" },
  { type: "EAN", label: "EAN (text)", binding: "EAN" },
  { type: "TEXT", label: "Vlastní text", binding: null },
  { type: "DATE", label: "Datum", binding: "DATE" },
  { type: "QR", label: "QR kód", binding: null },
  { type: "BARCODE", label: "Barcode", binding: null },
  { type: "IMAGE", label: "Obrázek produktu", binding: null },
];

// Odpověď GET /api/esl/templates/{id}: elements publikované (jinak nejnovější) verze,
// bez klientského `id` — to editor doplní při načtení.
interface TemplateDetail {
  id: string;
  elements: Omit<Element, "id">[];
}

const templatesFetcher = (path: string) => apiFetch<TemplateSummary[]>(path);

export default function TemplateEditorPage() {
  const { data: templates, mutate: mutateTemplates } = useSWR("/api/esl/templates/list", templatesFetcher);
  const { can } = useCurrentUser();
  const canWrite = can("template:write");
  const [activeTemplateId, setActiveTemplateId] = useState<string | null>(null);
  // Šablona, ke které `elements` skutečně patří. Nastavuje se VŽDY spolu s `elements`
  // (po úspěšném načtení, nebo při vytvoření nové šablony). Editor je použitelný jen
  // když loadedTemplateId === activeTemplateId — díky tomu nelze zobrazit ani
  // uložit elements jiné šablony, ani "falešně prázdný" stav před dokončením načtení.
  const [loadedTemplateId, setLoadedTemplateId] = useState<string | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [newTemplateName, setNewTemplateName] = useState("Nová šablona");
  const [elements, setElements] = useState<Element[]>([]);
  const [dragId, setDragId] = useState<string | null>(null);
  const canvasRef = useRef<HTMLDivElement>(null);
  // Čítač požadavků: odpověď (i chyba) starší než poslední výběr se zahodí (rychlý přechod A → B).
  const loadSeqRef = useRef(0);

  const activeTemplate = templates?.find((t) => t.id === activeTemplateId);
  const editorReady = activeTemplateId !== null && loadedTemplateId === activeTemplateId;
  const isLoadingTemplate = activeTemplateId !== null && !editorReady && loadError === null;
  const CANVAS_W = activeTemplate?.display_width || 296;
  const CANVAS_H = activeTemplate?.display_height || 128;

  function addElement(opt: (typeof BINDING_OPTIONS)[number]) {
    const el: Element = {
      id: crypto.randomUUID(),
      type: opt.type,
      x: 10,
      y: 10,
      width: opt.type === "QR" || opt.type === "IMAGE" || opt.type === "BARCODE" ? 40 : 100,
      height: opt.type === "QR" || opt.type === "IMAGE" || opt.type === "BARCODE" ? 40 : 20,
      font: "default",
      size: 12,
      alignment: "left",
      data_binding: opt.binding,
      visibility_condition: opt.type === "PROMOTION_PRICE" ? "promotion.exists" : null,
      static_text: opt.binding ? null : opt.type === "TEXT" ? "Text" : null,
    };
    setElements((prev) => [...prev, el]);
  }

  function handleMouseDown(id: string) {
    setDragId(id);
  }

  function handleMouseMove(e: React.MouseEvent) {
    if (!dragId || !canvasRef.current) return;
    const rect = canvasRef.current.getBoundingClientRect();
    const x = Math.max(0, Math.min(CANVAS_W - 10, e.clientX - rect.left));
    const y = Math.max(0, Math.min(CANVAS_H - 10, e.clientY - rect.top));
    setElements((prev) => prev.map((el) => (el.id === dragId ? { ...el, x: Math.round(x), y: Math.round(y) } : el)));
  }

  function handleMouseUp() {
    setDragId(null);
  }

  async function selectTemplate(id: string | null) {
    const seq = ++loadSeqRef.current;
    setActiveTemplateId(id);
    setLoadedTemplateId(null);
    setLoadError(null);
    setDragId(null);
    if (!id) return;

    try {
      const detail = await apiFetch<TemplateDetail>(`/api/esl/templates/${id}`);
      if (seq !== loadSeqRef.current) return;
      if (!Array.isArray(detail.elements)) throw new Error("Neplatná odpověď serveru");
      setElements(detail.elements.map((el) => ({ ...el, id: crypto.randomUUID() })));
      setLoadedTemplateId(id);
    } catch (err) {
      if (seq !== loadSeqRef.current) return;
      setLoadError(err instanceof Error ? err.message : "Neznámá chyba");
    }
  }

  async function createTemplate() {
    const t = await apiFetch<{ id: string; name: string }>("/api/esl/templates", {
      method: "POST",
      body: JSON.stringify({ name: newTemplateName, display_width: 296, display_height: 128 }),
    });
    mutateTemplates();
    // Nová šablona nemá žádnou verzi — prázdné elements jsou tu správný výchozí stav.
    loadSeqRef.current++;
    setActiveTemplateId(t.id);
    setElements([]);
    setLoadedTemplateId(t.id);
    setLoadError(null);
  }

  async function saveVersion(publish: boolean) {
    // Nikdy neukládej, dokud elements nepatří k aktivní šabloně (loading / chyba načtení).
    if (!activeTemplateId || loadedTemplateId !== activeTemplateId) return;
    await apiFetch(`/api/esl/templates/${activeTemplateId}/versions`, {
      method: "POST",
      body: JSON.stringify({ elements: elements.map(({ id: _id, ...rest }) => rest), publish }),
    });
    alert(publish ? "Šablona publikována" : "Verze uložena jako koncept");
  }

  return (
    <AppShell>
      <h1 className="mb-6 text-lg font-semibold">Šablony cenovek</h1>

      <div className="mb-4 flex items-center gap-2">
        <label htmlFor="template-select" className="sr-only">Šablona</label>
        <select
          id="template-select"
          value={activeTemplateId || ""}
          onChange={(e) => selectTemplate(e.target.value || null)}
          className="rounded-lg border border-gray-300 px-3 py-2 text-sm"
        >
          <option value="">— Vyberte šablonu —</option>
          {templates?.map((t) => (
            <option key={t.id} value={t.id}>{t.name}</option>
          ))}
        </select>
        {/* E2E-2: zápis šablon jen s TEMPLATE_WRITE (backend require_permission); ostatní jen prohlížejí. */}
        {canWrite && (
          <>
            <label htmlFor="new-template-name" className="sr-only">Název nové šablony</label>
            <input
              id="new-template-name"
              value={newTemplateName}
              onChange={(e) => setNewTemplateName(e.target.value)}
              className="rounded-lg border border-gray-300 px-3 py-2 text-sm"
            />
            <button onClick={createTemplate} className="rounded-lg border border-gray-300 px-3 py-2 text-sm hover:bg-gray-50">
              + Nová šablona
            </button>
          </>
        )}
      </div>

      {isLoadingTemplate && <p className="text-sm text-gray-500">Načítám šablonu…</p>}

      {activeTemplateId && loadError && (
        <div role="alert" className="mb-4 flex items-center gap-3 rounded-lg border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">
          <span>Šablonu se nepodařilo načíst: {loadError}. Úpravy a publikace jsou zablokované.</span>
          <button onClick={() => selectTemplate(activeTemplateId)} className="rounded-md border border-red-300 px-2 py-1 text-xs hover:bg-red-100">
            Zkusit znovu
          </button>
        </div>
      )}

      {editorReady && (
        <div className="grid grid-cols-4 gap-6">
          {canWrite ? (
          <div className="rounded-xl border border-gray-200 bg-white p-4">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Prvky</h2>
            <div className="space-y-1">
              {BINDING_OPTIONS.map((opt) => (
                <button
                  key={opt.type}
                  onClick={() => addElement(opt)}
                  className="block w-full rounded-md border border-gray-200 px-2 py-1.5 text-left text-xs hover:bg-gray-50"
                >
                  + {opt.label}
                </button>
              ))}
            </div>

            <div className="mt-6 flex flex-col gap-2">
              <button onClick={() => saveVersion(false)} className="rounded-lg border border-gray-300 px-3 py-2 text-xs hover:bg-gray-50">
                Uložit koncept
              </button>
              <button onClick={() => saveVersion(true)} className="rounded-lg bg-brand-500 px-3 py-2 text-xs font-medium text-white hover:bg-brand-600">
                Publikovat
              </button>
            </div>
          </div>
          ) : (
            <div className="rounded-xl border border-gray-200 bg-white p-4 text-xs text-gray-500">
              Šablony si můžete prohlédnout, úpravy vyžadují oprávnění template:write.
            </div>
          )}

          <div className="col-span-2">
            <p className="mb-2 text-xs text-gray-500">
              Náhled displeje {CANVAS_W}×{CANVAS_H}px — prvky přetáhněte myší.
            </p>
            <div
              ref={canvasRef}
              onMouseMove={handleMouseMove}
              onMouseUp={handleMouseUp}
              onMouseLeave={handleMouseUp}
              className="relative select-none border border-gray-400 bg-white"
              style={{ width: CANVAS_W, height: CANVAS_H }}
            >
              {elements.map((el) => (
                <div
                  key={el.id}
                  onMouseDown={() => handleMouseDown(el.id)}
                  className="absolute cursor-move border border-dashed border-brand-500 bg-brand-50/60 text-[9px] text-brand-700"
                  style={{ left: el.x, top: el.y, width: el.width, height: el.height }}
                >
                  {el.static_text || el.data_binding || el.type}
                </div>
              ))}
            </div>
          </div>

          <div className="rounded-xl border border-gray-200 bg-white p-4">
            <h2 className="mb-3 text-sm font-semibold text-gray-700">Prvky ({elements.length})</h2>
            <ul className="space-y-2 text-xs">
              {elements.map((el) => (
                <li key={el.id} className="rounded-md border border-gray-100 p-2">
                  <div className="font-medium">{el.type}</div>
                  <div className="text-gray-400">x:{el.x} y:{el.y}</div>
                  {canWrite && (
                    <button
                      onClick={() => setElements((prev) => prev.filter((e) => e.id !== el.id))}
                      className="mt-1 text-red-500 hover:underline"
                    >
                      Odebrat
                    </button>
                  )}
                </li>
              ))}
            </ul>
          </div>
        </div>
      )}
    </AppShell>
  );
}
