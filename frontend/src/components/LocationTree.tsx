"use client";

import { useState } from "react";
import useSWR, { mutate } from "swr";
import ConfirmDialog from "@/components/ConfirmDialog";
import { apiFetch, ApiError } from "@/lib/api";
import {
  describeApiError, LOCATION_LEVELS, LocationLevel, storeDepartmentsPath, validateName,
} from "@/lib/storeHelpers";
import { LocationItem } from "@/types";

const listFetcher = (path: string) => apiFetch<LocationItem[]>(path);

const EMPTY_LABEL: Record<LocationLevel, string> = {
  department: "Zatím žádná oddělení.",
  aisle: "Zatím žádné uličky.",
  shelf: "Zatím žádné regály.",
  position: "Zatím žádné pozice.",
};

function itemText(level: LocationLevel, item: LocationItem): string {
  return (LOCATION_LEVELS[level].field === "label" ? item.label : item.name) ?? "";
}

function Breadcrumb({ path }: { path: string[] }) {
  return <span className="font-medium text-gray-700">{path.join(" → ")}</span>;
}

/**
 * STORE-UI-2: drill-down strom Store → Oddělení → Ulička → Regál → Pozice.
 *
 * Lazy loading: při otevření detailu prodejny se načte JEN seznam oddělení
 * (1 request). Children každé větve se načítají teprve po jejím rozbalení
 * (SWR klíč existuje jen pro rozbalený uzel) — žádný N+1 request storm.
 *
 * Každá mutation revaliduje přesně ten SWR klíč seznamu, do kterého objekt
 * patří (GET endpoint parenta) — žádný optimistic update, UI vždy ukazuje
 * backend truth. Parent ID uživatel nikdy nezadává: plyne ze struktury stromu.
 */
// E2E-2: `canWrite` (STORE_WRITE) řídí jen zobrazení mutací; čtení stromu mají všichni, komu
// backend prodejnu zpřístupní (require_store_access). Backend zůstává autoritou.
export default function LocationTree({ storeId, storeName, canWrite = false }: { storeId: string; storeName: string; canWrite?: boolean }) {
  return (
    <LocationChildren
      childLevel="department"
      childrenKey={storeDepartmentsPath(storeId)}
      path={[`Prodejna ${storeName}`]}
      canWrite={canWrite}
    />
  );
}

function LocationChildren({
  childLevel, childrenKey, path, canWrite,
}: {
  childLevel: LocationLevel;
  childrenKey: string;
  path: string[];
  canWrite: boolean;
}) {
  const cfg = LOCATION_LEVELS[childLevel];
  const { data, error, isLoading } = useSWR(childrenKey, listFetcher, { shouldRetryOnError: false });
  const [adding, setAdding] = useState(false);
  const [value, setValue] = useState("");
  const [formError, setFormError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function handleCreate() {
    const err = validateName(value, cfg.maxLength, cfg.field === "label" ? "Popisek" : "Název");
    if (err) {
      setFormError(err);
      return;
    }
    setBusy(true);
    setFormError(null);
    try {
      // Zachovaný STORE-BE-1 kontrakt: create bere název jako query param
      // (?name=... / ?label=...), ne JSON body.
      await apiFetch(`${childrenKey}?${cfg.field}=${encodeURIComponent(value.trim())}`, { method: "POST" });
      await mutate(childrenKey);
      setValue("");
      setAdding(false);
    } catch (e) {
      setFormError(describeApiError(e, `Vytvoření (${cfg.label}) selhalo`));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-1">
      {isLoading && <p className="py-1 text-xs text-gray-400">Načítám…</p>}
      {error && <p className="py-1 text-xs text-red-600">{describeApiError(error, "Načtení selhalo")}</p>}
      {data && data.length === 0 && <p className="py-1 text-xs text-gray-400">{EMPTY_LABEL[childLevel]}</p>}
      {data?.map((item) => (
        <LocationNode key={item.id} level={childLevel} item={item} parentChildrenKey={childrenKey} path={path} canWrite={canWrite} />
      ))}

      {adding ? (
        <div className="mt-2 rounded-lg border border-dashed border-gray-300 bg-gray-50 p-3">
          <p className="mb-2 text-xs text-gray-500">
            Nová položka ({cfg.label}) pod: <Breadcrumb path={path} />
          </p>
          <div className="flex gap-2">
            <input
              autoFocus
              aria-label={`Název nové položky (${cfg.label})`}
              value={value}
              maxLength={cfg.maxLength}
              placeholder={cfg.field === "label" ? "Popisek pozice" : `Název (${cfg.label})`}
              onChange={(e) => setValue(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") handleCreate();
                if (e.key === "Escape") setAdding(false);
              }}
              className="flex-1 rounded-lg border border-gray-300 px-3 py-1.5 text-sm"
            />
            <button
              onClick={handleCreate}
              disabled={busy}
              className="rounded-lg bg-brand-500 px-3 py-1.5 text-sm font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              {busy ? "Ukládám…" : "Vytvořit"}
            </button>
            <button
              onClick={() => {
                setAdding(false);
                setValue("");
                setFormError(null);
              }}
              disabled={busy}
              className="rounded-lg border border-gray-300 px-3 py-1.5 text-sm text-gray-600 hover:bg-gray-100"
            >
              Zrušit
            </button>
          </div>
          {formError && <p className="mt-2 text-xs text-red-600">{formError}</p>}
        </div>
      ) : (
        canWrite && !isLoading && !error && (
          <button onClick={() => setAdding(true)} className="mt-1 text-xs font-medium text-brand-600 hover:underline">
            + Přidat {cfg.accusative}
          </button>
        )
      )}
    </div>
  );
}

function LocationNode({
  level, item, parentChildrenKey, path, canWrite,
}: {
  level: LocationLevel;
  item: LocationItem;
  parentChildrenKey: string;
  path: string[];
  canWrite: boolean;
}) {
  const cfg = LOCATION_LEVELS[level];
  const text = itemText(level, item);
  const ownPath = [...path, `${cfg.label} ${text}`];

  const [expanded, setExpanded] = useState(false);
  const [renaming, setRenaming] = useState(false);
  const [renameValue, setRenameValue] = useState(text);
  const [renameError, setRenameError] = useState<string | null>(null);
  const [renameBusy, setRenameBusy] = useState(false);

  const [confirmOpen, setConfirmOpen] = useState(false);
  const [deleteBusy, setDeleteBusy] = useState(false);
  const [deleteError, setDeleteError] = useState<string | null>(null);

  async function handleRename() {
    const err = validateName(renameValue, cfg.maxLength, cfg.field === "label" ? "Popisek" : "Název");
    if (err) {
      setRenameError(err);
      return;
    }
    setRenameBusy(true);
    setRenameError(null);
    try {
      await apiFetch(cfg.itemPath(item.id), {
        method: "PATCH",
        body: JSON.stringify({ [cfg.field]: renameValue.trim() }),
      });
      await mutate(parentChildrenKey);
      setRenaming(false);
    } catch (e) {
      setRenameError(describeApiError(e, "Přejmenování selhalo"));
      if (e instanceof ApiError && e.status === 404) mutate(parentChildrenKey);
    } finally {
      setRenameBusy(false);
    }
  }

  async function handleDelete() {
    setDeleteBusy(true);
    setDeleteError(null);
    try {
      await apiFetch(cfg.itemPath(item.id), { method: "DELETE" });
      setConfirmOpen(false);
      // Žádné lokální odebrání — seznam se znovu načte z backendu.
      await mutate(parentChildrenKey);
    } catch (e) {
      // 409 (dependency) i jiné chyby: dialog zůstává otevřený, nic se neodstraní.
      setDeleteError(describeApiError(e, "Smazání selhalo"));
      if (e instanceof ApiError && e.status === 404) mutate(parentChildrenKey);
    } finally {
      setDeleteBusy(false);
    }
  }

  return (
    <div data-testid={`location-node-${text}`}>
      <div className="group flex items-center gap-2 rounded-md px-1 py-1 hover:bg-gray-50">
        {cfg.child ? (
          <button
            onClick={() => setExpanded((v) => !v)}
            aria-expanded={expanded}
            aria-label={`${expanded ? "Sbalit" : "Rozbalit"} ${cfg.label} ${text}`}
            className="flex h-5 w-5 items-center justify-center rounded text-xs text-gray-500 hover:bg-gray-200"
          >
            {expanded ? "▾" : "▸"}
          </button>
        ) : (
          <span className="inline-block h-5 w-5" />
        )}
        <span className="text-xs uppercase tracking-wide text-gray-400">{cfg.label}</span>

        {renaming ? (
          <div className="flex flex-1 flex-wrap items-center gap-2">
            <input
              autoFocus
              aria-label={`Nový název (${cfg.label} ${text})`}
              value={renameValue}
              maxLength={cfg.maxLength}
              onChange={(e) => setRenameValue(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") handleRename();
                if (e.key === "Escape") setRenaming(false);
              }}
              className="min-w-[12rem] flex-1 rounded-lg border border-gray-300 px-2 py-1 text-sm"
            />
            <button
              onClick={handleRename}
              disabled={renameBusy}
              className="rounded-lg bg-brand-500 px-3 py-1 text-xs font-medium text-white hover:bg-brand-600 disabled:opacity-40"
            >
              {renameBusy ? "Ukládám…" : "Uložit"}
            </button>
            <button
              onClick={() => {
                setRenaming(false);
                setRenameError(null);
              }}
              disabled={renameBusy}
              className="rounded-lg border border-gray-300 px-3 py-1 text-xs text-gray-600 hover:bg-gray-100"
            >
              Zrušit
            </button>
            <p className="w-full text-xs text-gray-500">
              Upravujete: <Breadcrumb path={ownPath} />
            </p>
            {renameError && <p className="w-full text-xs text-red-600">{renameError}</p>}
          </div>
        ) : (
          <>
            <button
              onClick={() => cfg.child && setExpanded((v) => !v)}
              className="flex-1 truncate text-left text-sm text-gray-800"
            >
              {text}
            </button>
            {canWrite && (<>
            <button
              aria-label={`Přejmenovat ${cfg.label} ${text}`}
              onClick={() => {
                setRenameValue(text);
                setRenameError(null);
                setRenaming(true);
              }}
              className="text-xs text-gray-500 hover:text-brand-600"
            >
              Přejmenovat
            </button>
            <button
              aria-label={`Smazat ${cfg.label} ${text}`}
              onClick={() => {
                setDeleteError(null);
                setConfirmOpen(true);
              }}
              className="text-xs text-gray-500 hover:text-red-600"
            >
              Smazat
            </button>
            </>)}
          </>
        )}
      </div>

      {expanded && cfg.child && cfg.childrenPath && (
        <div className="ml-3 border-l border-gray-200 pl-4">
          <LocationChildren childLevel={cfg.child} childrenKey={cfg.childrenPath(item.id)} path={ownPath} canWrite={canWrite} />
        </div>
      )}

      <ConfirmDialog
        open={confirmOpen}
        title={`Smazat ${cfg.accusative} „${text}“?`}
        confirmLabel="Ano, smazat"
        submittingLabel="Mažu…"
        submitting={deleteBusy}
        error={deleteError}
        onConfirm={handleDelete}
        onCancel={() => setConfirmOpen(false)}
      >
        <p>
          <Breadcrumb path={ownPath} />
        </p>
        <p>{cfg.deleteRule}</p>
        <p className="text-xs text-gray-500">Mazání je nevratné. Podřízené položky se nikdy nemažou automaticky.</p>
      </ConfirmDialog>
    </div>
  );
}
