// 8A-2B-9: sdílené typy a pomocníci pro provozní souhrn prodejen (management by exception).
// Čísla jsou z PERSISTED souhrnu (`store_operational_summary`), ne živý COUNT — backend vrací `computed_at`
// a `stale`; UI to vždy ukazuje (`Freshness`). Odkazy z čítačů vedou na seznamy se stejným filtrem, jaký
// čítač sčítá (backend: store_summary_service.DEVICE_COUNTERS).
import { useEffect, useState } from "react";

export type StoreHealth = "ONLINE" | "DEGRADED" | "OFFLINE" | "UNKNOWN";

export interface SummaryFreshness {
  computed_at: string | null;
  age_seconds: number | null;
  stale: boolean;
  interval_seconds: number;
}

export interface StoreSummaryCounters {
  device_total: number;
  device_in_sync: number;
  device_pending: number;
  device_unconfirmed: number;
  device_drift: number;
  device_failed: number;
  device_backoff: number;
  device_unreachable: number;
  device_low_battery: number;
  device_offline: number;
  device_online: number;
  device_error: number;
  device_out_of_sync: number;
  device_pending_update: number;
  gateways_total: number;
  gateways_online: number;
  gateways_degraded: number;
  gateways_offline: number;
  open_incidents: number;
  waiting_connectivity_ops: number;
  // 8A-2B-11: otevřené rozdíly z porovnání s pokladnou.
  price_mismatch_count: number;
  shelf_pos_mismatch_count: number;
  // 8A-2B-11B: cenovky s výjimkou zákonných náležitostí (jen u tenantů se zapnutými náležitostmi).
  device_reference_missing?: number;
  device_unit_price_missing?: number;
  device_produce_info_missing?: number;
  // 8A-2B-11BP: cenovka příliš malá pro čitelné zákonné údaje.
  device_label_too_small_discount?: number;
  device_label_too_small_required?: number;
}

// 8A-2B-11B: výjimky zákonných náležitostí cenovky — kód (filtr seznamu ESL `compliance_issue`), čítač souhrnu, popis.
export const COMPLIANCE_ISSUES: { code: string; counter: keyof StoreSummaryCounters; label: string }[] = [
  { code: "REFERENCE_MISSING", counter: "device_reference_missing", label: "chybí podklad pro oznámení slevy" },
  { code: "UNIT_PRICE_MISSING", counter: "device_unit_price_missing", label: "chybí údaj pro jednotkovou cenu" },
  { code: "PRODUCE_INFO_MISSING", counter: "device_produce_info_missing", label: "chybí povinný údaj o původu/jakosti" },
  { code: "LABEL_TOO_SMALL_DISCOUNT", counter: "device_label_too_small_discount", label: "cenovka příliš malá pro oznámení slevy" },
  { code: "LABEL_TOO_SMALL_REQUIRED", counter: "device_label_too_small_required", label: "cenovka příliš malá pro povinné údaje" },
];
export const COMPLIANCE_ISSUE_LABELS: Record<string, string> = Object.fromEntries(
  COMPLIANCE_ISSUES.map((issue) => [issue.code, issue.label]),
);

// 8A-2B-11: režim prodejny vůči hardware (backend: app/hardware/store_mode.py).
export type DispatchMode = "LIVE" | "SHADOW" | "PAUSED";
export const DISPATCH_MODES: DispatchMode[] = ["LIVE", "SHADOW", "PAUSED"];
export const MODE_LABELS: Record<DispatchMode, string> = {
  LIVE: "Ostrý provoz",
  SHADOW: "Stínový režim",
  PAUSED: "Pozastaveno",
};
export const MODE_DESCRIPTIONS: Record<DispatchMode, string> = {
  LIVE: "Změny se odesílají na cenovky.",
  SHADOW: "Ceny, obsah i náhledy se připravují, na cenovky se nic neodesílá. Běží porovnání s pokladnou.",
  PAUSED: "Na cenovky se nic neodesílá a s pokladnou se neporovnává (rekonstrukce, inventura).",
};
const MODE_COLORS: Record<DispatchMode, string> = {
  LIVE: "bg-green-50 text-green-700",
  SHADOW: "bg-indigo-100 text-indigo-700",
  PAUSED: "bg-gray-200 text-gray-700",
};

export function ModeBadge({ mode }: { mode: DispatchMode | undefined }) {
  const value: DispatchMode = mode ?? "LIVE";
  return (
    <span
      data-testid="mode-badge"
      data-mode={value}
      title={MODE_DESCRIPTIONS[value]}
      className={`inline-block whitespace-nowrap rounded-full px-2.5 py-0.5 text-xs font-medium ${MODE_COLORS[value]}`}
    >
      {MODE_LABELS[value]}
    </span>
  );
}

// Cenová výjimka prodejny (backend: store_summary_service.price_exception_of).
export const PRICE_EXCEPTION_LABELS: Record<string, string> = {
  SHELF_POS_MISMATCH: "Ceny na regálu se liší od pokladny déle, než je povoleno.",
  SHELF_PRICES_MAY_BE_STALE: "Prodejna je offline a v pokladně už platí nové ceny — ceny na regálu mohou být neaktuální.",
};

export interface StoreSummaryRow extends StoreSummaryCounters {
  store_id: string;
  store_name: string;
  city: string;
  region?: string | null;
  is_active: boolean;
  dispatch_mode?: DispatchMode;
  store_health: StoreHealth;
  oldest_pending_at: string | null;
  last_confirmed_update_at: string | null;
  // 8A-2B-11: od kdy trvá nejstarší rozdíl regál × pokladna a cenová výjimka prodejny.
  oldest_shelf_pos_mismatch_at?: string | null;
  price_exception?: string | null;
  is_exception: boolean;
  computed_at: string | null;
  stale: boolean;
}

export interface StoreSummaryPage extends SummaryFreshness {
  items: StoreSummaryRow[];
  total: number;
  limit: number;
  offset: number;
}

export interface StoreSummaryGateway {
  id: string;
  name: string;
  kind: string;
  lifecycle_status: string;
  health_status: StoreHealth;
  health_reason: string | null;
  health_changed_at: string | null;
  last_seen_at: string | null;
  open_incident_id: string | null;
}

export interface StoreSummaryIncident {
  id: string;
  timestamp: string;
  event_type: string;
  severity: "INFO" | "WARNING" | "CRITICAL";
  entity_type: string | null;
  entity_id: string | null;
  message: string;
}

export interface StoreSummaryDetail extends StoreSummaryRow {
  gateways: StoreSummaryGateway[];
  incidents: StoreSummaryIncident[];
  age_seconds: number | null;
  interval_seconds: number;
}

// 8A-2B-9B: store-level bloky — stejný tvar pro celek i pro jednu skupinu (region / město).
export interface SummaryBlocks {
  stores: {
    total: number; healthy: number; degraded: number; offline: number; unknown: number; exceptions: number;
    shadow?: number; paused?: number;   // 8A-2B-11: prodejny mimo ostrý provoz
  };
  esl: {
    total: number; confirmed: number; pending: number; unconfirmed: number; drift: number; failed: number;
    backoff: number; unreachable: number;
  };
  gateways: { total: number; online: number; degraded: number; offline: number };
  open_incidents: number;
  waiting_connectivity_ops: number;
  counters: StoreSummaryCounters;
}

// Mód dashboardu podle rozsahu uživatele (backend: app/services/dashboard_scope.py).
export type DashboardMode = "NETWORK" | "AREA" | "STORE" | "EMPTY";
export type DashboardGroupBy = "region" | "city" | "none";
export const UNASSIGNED_GROUP = "__none__";

export interface DashboardGroup extends SummaryBlocks {
  key: string;
  label: string;
}

export interface DashboardScopeStore {
  id: string;
  name: string;
  city: string;
  region: string | null;
}

export interface DashboardOverview extends SummaryFreshness, SummaryBlocks {
  mode: DashboardMode;
  scope: { mode: DashboardMode; store_count: number; stores: DashboardScopeStore[] | null; viewing_as: string | null };
  group_by: DashboardGroupBy;
  groups: DashboardGroup[];
  // KPI karty — stejné klíče jako dřívější /api/dashboard/summary.
  esl_total: number;
  esl_online: number;
  esl_offline: number;
  esl_low_battery: number;
  esl_errors: number;
  esl_out_of_sync: number;
  pending_updates: number;
  last_erp_sync: string | null;
  last_erp_sync_status: string | null;
  unresolved_events: number;
}

// Čekající hardware operace zařízení (GET /api/esl?with_waiting=true) / řádek GET /api/hardware-operations.
export interface WaitingOperation {
  id: string;
  kind: string;
  status: string;
  normalized_failure: string | null;
  failure_code: string | null;
  next_attempt_at: string | null;
  attempt_count: number;
  max_attempts: number;
}

// Souhrn i seznamy se obnovují nejvýš jednou za 30 s (přepočet běží po minutě).
export const SUMMARY_REFRESH_MS = 30000;

export const HEALTH_LABELS: Record<StoreHealth, string> = {
  ONLINE: "V pořádku",
  DEGRADED: "Degradovaná",
  OFFLINE: "Offline",
  UNKNOWN: "Neznámý stav",
};

const HEALTH_COLORS: Record<StoreHealth, string> = {
  ONLINE: "bg-green-100 text-green-700",
  DEGRADED: "bg-amber-100 text-amber-700",
  OFFLINE: "bg-red-100 text-red-700",
  UNKNOWN: "bg-gray-100 text-gray-500",
};

export function HealthBadge({ health }: { health: StoreHealth }) {
  return (
    <span
      data-health={health}
      className={`inline-block rounded-full px-2.5 py-0.5 text-xs font-medium ${HEALTH_COLORS[health] ?? HEALTH_COLORS.UNKNOWN}`}
    >
      {HEALTH_LABELS[health] ?? health}
    </span>
  );
}

export const DISPLAY_STATE_LABELS: Record<string, string> = {
  IN_SYNC: "Potvrzeno",
  PENDING: "Čeká na doručení",
  UNCONFIRMED: "Nepotvrzeno",
  DRIFT: "Jiný obsah na displeji",
  FAILED: "Selhalo",
  UNKNOWN: "Neznámý stav obsahu",
};

// Třídy provozní taxonomie selhání (backend: app/hardware/operations.py::NormalizedFailure).
export const FAILURE_LABELS: Record<string, string> = {
  TRANSIENT_TRANSPORT: "dočasná chyba přenosu",
  RATE_LIMITED: "provider omezuje požadavky",
  GATEWAY_UNREACHABLE: "nedostupná gateway",
  UNKNOWN_OUTCOME: "nejistý výsledek",
  DEVICE_REJECTED: "zařízení odmítlo",
  DEVICE_UNRESPONSIVE: "zařízení neodpovídá",
  CREDENTIAL_INVALID: "neplatné přihlašovací údaje",
  PROVIDER_CONFIG_INVALID: "chybná konfigurace providera",
  TENANT_MAPPING_CONFLICT: "konflikt přiřazení u providera",
  UNSUPPORTED_FIRMWARE: "nepodporovaný firmware",
  CAPABILITY_MISMATCH: "zařízení operaci neumí",
  CONFIG_ERROR: "chyba konfigurace",
  VERIFICATION_MISMATCH: "ověření ukázalo jiný obsah",
  DEADLINE_EXCEEDED: "nestihlo se do termínu",
  INTERNAL_ERROR: "chyba platformy",
};

/** Odkaz na seznam ESL se stejným filtrem, jaký sčítá čítač souhrnu. */
export function eslHref(filter: Record<string, string> = {}, storeId?: string): string {
  const params = new URLSearchParams(storeId ? { store_id: storeId, ...filter } : filter);
  const query = params.toString();
  return query ? `/esl?${query}` : "/esl";
}

export function formatDuration(seconds: number): string {
  if (seconds < 90) return `${Math.max(0, Math.round(seconds))} s`;
  if (seconds < 5400) return `${Math.round(seconds / 60)} min`;
  if (seconds < 172800) return `${Math.round(seconds / 3600)} h`;
  return `${Math.round(seconds / 86400)} d`;
}

/** "před 3 min" pro čas v minulosti; null -> pomlčka. */
export function formatAgo(iso: string | null, now: number = Date.now()): string {
  if (!iso) return "—";
  return `před ${formatDuration((now - new Date(iso).getTime()) / 1000)}`;
}

/** Proč a do kdy operace čeká — jedna věta pro operátora. */
export function describeWaiting(op: WaitingOperation, now: number = Date.now()): string {
  const reason = op.normalized_failure ? FAILURE_LABELS[op.normalized_failure] ?? op.normalized_failure : null;
  const remaining = op.next_attempt_at ? (new Date(op.next_attempt_at).getTime() - now) / 1000 : null;
  const when = remaining === null ? null : remaining <= 0 ? "každou chvíli" : `za ${formatDuration(remaining)}`;
  let text: string;
  if (op.status === "WAITING_CONNECTIVITY") {
    text = when ? `Čeká na konektivitu, další zkouška ${when}` : "Čeká na obnovu konektivity";
  } else {
    text = `Další pokus ${when ?? "není naplánován"} (${op.attempt_count}/${op.max_attempts})`;
  }
  return reason ? `${text} — ${reason}` : text;
}

/** Aktuální čas, který se sám posouvá (stáří souhrnu a zbývající časy se nepřekreslují jen s novými daty). */
export function useNow(intervalMs: number = 5000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), intervalMs);
    return () => clearInterval(timer);
  }, [intervalMs]);
  return now;
}

/** "Aktualizováno před N s" + výrazné označení neaktuálního souhrnu. */
export function Freshness({ value, now }: { value: SummaryFreshness | undefined; now: number }) {
  if (!value) return null;
  if (!value.computed_at) {
    return (
      <span data-testid="summary-freshness" data-stale="true" className="rounded-md bg-amber-50 px-2 py-1 text-xs text-amber-700">
        Souhrn ještě nebyl spočítán
      </span>
    );
  }
  // Stáří se počítá v prohlížeči od `computed_at`; hranice "neaktuální" = 3 intervaly přepočtu (stejně jako API).
  const age = Math.max(0, (now - new Date(value.computed_at).getTime()) / 1000);
  const stale = value.stale || age > 3 * value.interval_seconds;
  return (
    <span
      data-testid="summary-freshness"
      data-stale={stale ? "true" : "false"}
      title={`Souhrn se přepočítává každých ${formatDuration(value.interval_seconds)}`}
      className={`rounded-md px-2 py-1 text-xs ${stale ? "bg-amber-50 font-medium text-amber-700" : "text-gray-400"}`}
    >
      {stale ? "Neaktuální — " : ""}aktualizováno před {formatDuration(age)}
    </span>
  );
}
