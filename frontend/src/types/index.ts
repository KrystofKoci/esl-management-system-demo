// RBAC (viz claude/rbac-and-user-management-esl.md) — odpověď GET /api/auth/me,
// jediný zdroj role přihlášeného uživatele pro frontend enforcement.
export interface CurrentUser {
  id: string;
  email: string;
  full_name: string | null;
  role: "SUPER_ADMIN" | "TENANT_ADMIN" | "STORE_MANAGER" | "STORE_OPERATOR" | "READ_ONLY";
  // E2E-2: efektivní permission kódy z /api/auth/me (UX gating; autoritou je backend).
  permissions?: string[];
  // SEC-PROD-3: po admin resetu hesla musí uživatel heslo změnit (API do té doby vrací 403).
  must_change_password?: boolean;
  // 8A-2B-9B: mód dashboardu podle store scope (jen UX: který pohled a menu ukázat) a počet přiřazených prodejen.
  dashboard_mode?: "NETWORK" | "AREA" | "STORE" | "EMPTY";
  store_count?: number | null;
}

export interface RoleSummary {
  id: string;
  name: string;
}

export interface ManagedUser {
  id: string;
  email: string;
  full_name: string | null;
  is_active: boolean;
  role: RoleSummary;
  store_ids: string[];
  created_at: string;
  mfa_enabled?: boolean;      // 8A-2B-12B: stav MFA (správa uživatelů)
  forgotten?: boolean;        // 8A-2B-12B: účet byl pseudonymizován (GDPR)
}

export interface Product {
  id: string;
  ean: string | null;
  sku: string | null;
  name: string;
  base_price: number;
  currency: string;
  unit_price: number | null;
  unit_price_unit: string | null;
}

export interface Store {
  id: string;
  external_id: string | null;
  name: string;
  address: string;
  city: string;
  postal_code: string;
  // STORE-BE-1: StoreOut vrací i GPS (nullable).
  gps_lat: number | null;
  gps_lng: number | null;
  is_active: boolean;
  // 8A-2B-9B: volitelný region (kraj / oblast); prázdné = „Nezařazeno“.
  region?: string | null;
  // 8A-2B-11: režim prodejny vůči hardware — mění se jen přes /api/stores/{id}/dispatch-mode.
  dispatch_mode?: "LIVE" | "SHADOW" | "PAUSED";
  dispatch_mode_changed_at?: string | null;
}

// STORE-UI-2: položka location hierarchie tak, jak ji vrací /api/locations/*
// — Department/Aisle/Shelf mají `name`, ShelfPosition má `label`.
export interface LocationItem {
  id: string;
  name?: string;
  label?: string;
}

export interface ESLDevice {
  id: string;
  hardware_id: string;
  manufacturer: string;
  model: string;
  adapter_type: string;
  status: "ONLINE" | "OFFLINE" | "LOW_BATTERY" | "ERROR" | "UPDATING" | "UNKNOWN";
  battery_percentage: number | null;
  last_seen: string | null;
  store_id: string | null;
  assigned_product_id: string | null;
  desired_price: number | null;
  actual_price: number | null;
  sync_status: "IN_SYNC" | "OUT_OF_SYNC" | "UNKNOWN";
  capabilities: Record<string, unknown>;
  // SEC-SIM-1: server-side rozhodnutí (jen v detailu GET /api/esl/{id}; seznam vrací false).
  can_simulate: boolean;
  simulator_available: boolean;
  // E2E-2: jen v detailu (GET /api/esl/{id}), jinak null.
  store_name?: string | null;
  product_name?: string | null;
  shelf_position_id?: string | null;
  location_path?: string | null;
  template_mode?: "AUTO" | "FIXED" | null;
  render_template_name?: string | null;
  render_template_role?: string | null;
  render_template_version?: number | null;
  // PERF-2B: souhrn přiřazeného produktu (seznam, lookup i detail) — bez GET /api/products/{id} na řádek.
  product_ean?: string | null;
  // 8A-2B-5: autoritativní stav obsahu displeje (sync_status výše je kompatibilní projekce).
  display_sync_state?: string;
  // 8A-2B-10: otisk a verze cílového obsahu (mění se s každým novým obsahem; klíč pro obnovu náhledu).
  desired_fingerprint?: string | null;
  desired_version?: number;
  // 8A-2B-9: čekající hardware operace (RETRY_WAIT / WAITING_CONNECTIVITY) — jen v seznamu s `with_waiting=true`.
  waiting_operation?: {
    id: string;
    kind: string;
    status: string;
    normalized_failure: string | null;
    failure_code: string | null;
    next_attempt_at: string | null;
    attempt_count: number;
    max_attempts: number;
  } | null;
}

// PERF-2B: stránka GET /api/esl (stejná konvence jako notifikace / events page).
export interface ESLDevicePage {
  items: ESLDevice[];
  total: number;
  limit: number;
  offset: number;
}

export interface DashboardSummary {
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

export interface SystemEventEntry {
  id: string;
  timestamp: string;
  event_type: string;
  severity: "INFO" | "WARNING" | "CRITICAL";
  entity_type: string | null;
  entity_id: string | null;
  message: string;
  is_resolved: boolean;
  payload: Record<string, unknown> | null;
  // RECOVERY-2: kdy/kdo vyřešil (auto resolve = resolved_by null) a server-side
  // rozhodnutí, zda smí AKTUÁLNÍ uživatel událost vyřešit (stejná autorizace jako API).
  resolved_at: string | null;
  resolved_by: string | null;
  can_resolve: boolean;
}

export interface AuditLogEntry {
  id: string;
  timestamp: string;
  user: string | null;
  action: string;
  entity_type: string | null;
  entity_id: string | null;
  store_id: string | null;
  old_value: Record<string, unknown> | null;
  new_value: Record<string, unknown> | null;
  source: string;
  success: boolean;
  details: Record<string, unknown> | null;
  // 8A-2B-12A: bezpečnostní událost (přihlášení, MFA, role, exporty…) má kategorii SECURITY a kód události.
  category?: "AUDIT" | "SECURITY";
  event_code?: string | null;
}

// PERF-2D: GET /api/audit/page — keyset stránka (nejnovější první). `next_cursor = null` = konec historie.
export interface AuditLogPage {
  items: AuditLogEntry[];
  next_cursor: string | null;
  limit: number;
}

// USER ATTRIBUTION / "KDO PROVEDL ZMĚNU" (viz claude/user-attribution-esl.md).
// USER = konkrétní přihlášený uživatel; SYSTEM = automatická akce (retry,
// reconciliace, naplánovaná cena, ...) — nikdy fiktivní DB uživatel; UNKNOWN =
// starší záznam, u kterého se jméno nepodařilo dohledat (uživatel smazán).
export interface DeviceTimelineActor {
  type: "USER" | "SYSTEM" | "UNKNOWN";
  user_id: string | null;
  display_name: string;
}

// GET /api/esl/{device_id}/timeline — device history / troubleshooting view.
// Sloučené SystemEvent + AuditLog (viz backend/app/services/timeline_service.py),
// žádný nový model — `source` říká, ze kterého z těch dvou existujících zdrojů
// položka pochází.
export interface DeviceTimelineItem {
  id: string;
  timestamp: string;
  source: "SYSTEM_EVENT" | "AUDIT_LOG";
  type: string;
  severity: "INFO" | "WARNING" | "CRITICAL";
  title: string;
  message: string;
  status: string | null;
  job_id: string | null;
  job_item_id: string | null;
  attempt: number | null;
  is_resolved: boolean | null;
  actor: DeviceTimelineActor;
}

export interface DeviceTimelineResponse {
  device_id: string;
  limit: number;
  offset: number;
  total: number;
  items: DeviceTimelineItem[];
}

// NOTIFY-2: in-app notifikace (per-user read stav) vs. incident (SystemEvent.is_resolved).
export interface NotificationEventRef {
  id: string;
  event_type: string;
  message: string;
  entity_type: string | null;
  entity_id: string | null;
  is_resolved: boolean;
  resolved_at: string | null;
  retry_exhausted: boolean;
  can_resolve: boolean;
}

export interface NotificationItem {
  id: string;
  created_at: string;
  read_at: string | null;
  kind: "INCIDENT" | "ESCALATION" | "DIGEST" | "RESOLVED";
  category: string;
  severity: "INFO" | "WARNING" | "CRITICAL";
  title: string;
  store_id: string | null;
  event: NotificationEventRef | null;
}

export interface NotificationFeed {
  total: number;
  limit: number;
  offset: number;
  items: NotificationItem[];
}

export interface EventPage {
  total: number;
  limit: number;
  offset: number;
  items: (SystemEventEntry & { category: string; store_id: string | null })[];
}

export interface NotificationPreferenceItem {
  channel: "IN_APP" | "EMAIL";
  category: string;
  category_label: string;
  enabled: boolean;
  min_severity: "INFO" | "WARNING" | "CRITICAL";
  is_default: boolean;
}

export interface NotificationPreferences {
  email_server_enabled: boolean;
  severities: string[];
  items: NotificationPreferenceItem[];
}
