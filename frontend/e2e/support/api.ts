/**
 * E2E-2: API helpery — skutečné přihlášení přes /api/auth/login (žádné mockování auth),
 * lookup entit, simulator controls VÝHRADNĚ přes SEC-SIM-1 endpointy, aktuální stav
 * zařízení/eventů/notifikací. Žádné přímé Redis/DB mutace.
 */
import { APIRequestContext, APIResponse, request } from "@playwright/test";
import { USERS, Role } from "./data";
import fs from "node:fs";
import path from "node:path";
import { AUTH_DIR, E2E_BASE_URL, assertE2EUrl, e2ePassword } from "./env";
import { nextTotpStep, totp } from "./totp";

export interface Tokens {
  access_token: string;
  refresh_token: string;
}

export interface Device {
  id: string;
  hardware_id: string;
  status: string;
  store_id: string | null;
  assigned_product_id: string | null;
  desired_price: number | null;
  actual_price: number | null;
  sync_status: "IN_SYNC" | "OUT_OF_SYNC" | "UNKNOWN";
  store_name?: string | null;
  product_name?: string | null;
  location_path?: string | null;
  template_mode?: string | null;
  render_template_name?: string | null;
  render_template_role?: string | null;
}

export interface NotificationItem {
  id: string;
  read_at: string | null;
  kind: string;
  event: { id: string; event_type: string; entity_id: string | null; is_resolved: boolean; retry_exhausted: boolean; can_resolve: boolean } | null;
}

export interface EventEntry {
  id: string;
  event_type: string;
  entity_id: string | null;
  is_resolved: boolean;
  payload?: Record<string, unknown> | null;
}

async function newRawContext(): Promise<APIRequestContext> {
  return request.newContext({ baseURL: E2E_BASE_URL, ignoreHTTPSErrors: true });
}

/** Skutečný login přes backend. Token se nikdy nelogguje. */
export async function loginTokens(role: Role, password: string = e2ePassword()): Promise<Tokens> {
  const ctx = await newRawContext();
  try {
    const user = USERS[role];
    const res = await ctx.post("/api/auth/login", {
      data: { tenant_slug: user.tenant, email: user.email, password },
    });
    if (res.status() !== 200) throw new Error(`Login ${role} selhal: HTTP ${res.status()}`);
    const body = (await res.json()) as Tokens & { mfa_required?: boolean; mfa_enrollment_required?: boolean; mfa_token?: string };
    if (!body.mfa_required) return body;
    // 8A-2B-12A: správci mají povinné MFA (tajemství ze seedu). Kód jednoho časového kroku jde u účtu použít jen
    // jednou — souběžný login téhož účtu z jiného testu proto počká na další krok a zkusí to znovu.
    if (body.mfa_enrollment_required) throw new Error(`Login ${role}: účet nemá zapsané MFA (seed).`);
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const verified = await ctx.post("/api/auth/login/mfa/verify", { data: { mfa_token: body.mfa_token, code: totp() } });
      if (verified.status() === 200) return (await verified.json()) as Tokens;
      if (verified.status() !== 401) throw new Error(`MFA ${role} selhalo: HTTP ${verified.status()}`);
      await nextTotpStep();
    }
    throw new Error(`MFA ${role} selhalo: kód opakovaně odmítnut`);
  } finally {
    await ctx.dispose();
  }
}

/** SEC-PROD-3: přímé volání auth endpointů bez přihlášeného kontextu (refresh, me s daným tokenem). */
export async function authCall(
  path: "/api/auth/refresh" | "/api/auth/me", token: string,
): Promise<{ status: number; body: Record<string, unknown> }> {
  const ctx = await newRawContext();
  try {
    const res = path === "/api/auth/refresh"
      ? await ctx.post(path, { data: { refresh_token: token } })
      : await ctx.get(path, { headers: { Authorization: `Bearer ${token}` } });
    const body = res.headers()["content-type"]?.includes("json") ? await res.json() : {};
    return { status: res.status(), body };
  } finally {
    await ctx.dispose();
  }
}

/**
 * 8A-2B-12A: správci mají MFA a kód jednoho časového kroku jde použít jen jednou, takže nový login správce je možný
 * nejvýš jednou za 30 s. API klient správce proto sdílí session, kterou založil global setup (storageState role);
 * když už neplatí, přihlásí se znovu. Ostatní role se dál přihlašují pokaždé nově.
 */
async function sharedAdminTokens(role: Role): Promise<Tokens | null> {
  if (!["TENANT_ADMIN", "SUPER_ADMIN"].includes(USERS[role].role)) return null;
  try {
    const state = JSON.parse(fs.readFileSync(path.join(AUTH_DIR, `${role}.json`), "utf8"));
    const stored: { name: string; value: string }[] = state.origins[0].localStorage;
    const access = stored.find((item) => item.name === "access_token")?.value ?? "";
    const refresh = stored.find((item) => item.name === "refresh_token")?.value ?? "";
    const me = await authCall("/api/auth/me", access);
    return me.status === 200 ? { access_token: access, refresh_token: refresh } : null;
  } catch {
    return null;
  }
}

export class Api {
  private constructor(
    readonly role: Role,
    private readonly ctx: APIRequestContext,
  ) {}

  static async as(role: Role): Promise<Api> {
    const tokens = (await sharedAdminTokens(role)) ?? (await loginTokens(role));
    const ctx = await request.newContext({
      baseURL: E2E_BASE_URL,
      ignoreHTTPSErrors: true,
      extraHTTPHeaders: { Authorization: `Bearer ${tokens.access_token}` },
    });
    return new Api(role, ctx);
  }

  async dispose(): Promise<void> {
    await this.ctx.dispose();
  }

  async raw(method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE", path: string, data?: unknown): Promise<APIResponse> {
    assertE2EUrl(path);
    return this.ctx.fetch(path, { method, data });
  }

  async json<T>(method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE", path: string, data?: unknown): Promise<T> {
    const res = await this.raw(method, path, data);
    if (!res.ok()) throw new Error(`${this.role} ${method} ${path} -> HTTP ${res.status()}: ${await res.text()}`);
    return (res.status() === 204 ? undefined : await res.json()) as T;
  }

  get<T>(path: string): Promise<T> {
    return this.json<T>("GET", path);
  }

  post<T>(path: string, data?: unknown): Promise<T> {
    return this.json<T>("POST", path, data);
  }

  // ---------------------------------------------------------------- lookup
  async device(hardwareId: string): Promise<Device> {
    const found = await this.get<Device[]>(`/api/esl/search/lookup?q=${encodeURIComponent(hardwareId)}`);
    const exact = found.find((d) => d.hardware_id === hardwareId);
    if (!exact) throw new Error(`Zařízení ${hardwareId} není pro ${this.role} viditelné`);
    return this.get<Device>(`/api/esl/${exact.id}`);
  }

  deviceById(id: string): Promise<Device> {
    return this.get<Device>(`/api/esl/${id}`);
  }

  async store(name: string): Promise<{ id: string; name: string }> {
    const stores = await this.get<{ id: string; name: string }[]>("/api/stores");
    const s = stores.find((x) => x.name === name);
    if (!s) throw new Error(`Prodejna ${name} není pro ${this.role} viditelná`);
    return s;
  }

  async product(name: string): Promise<{ id: string; name: string; base_price: number }> {
    const found = await this.get<{ id: string; name: string; base_price: number }[]>(
      `/api/products?q=${encodeURIComponent(name)}`,
    );
    const p = found.find((x) => x.name === name);
    if (!p) throw new Error(`Produkt ${name} není pro ${this.role} viditelný`);
    return p;
  }

  // ---------------------------------------------------------------- simulator (SEC-SIM-1)
  simulator(deviceId: string): Promise<{ display: { confirmed_price: number | null; confirmed_image_base64: string | null; online: boolean } | null }> {
    return this.get(`/api/esl/${deviceId}/simulator`);
  }

  simulateUpdateFailure(deviceId: string, opts: { count?: number; always?: boolean }): Promise<unknown> {
    const q = new URLSearchParams();
    if (opts.count !== undefined) q.set("count", String(opts.count));
    if (opts.always) q.set("always", "true");
    return this.post(`/api/esl/${deviceId}/simulate-update-failure?${q.toString()}`);
  }

  simulateUpdateRecovery(deviceId: string): Promise<unknown> {
    return this.post(`/api/esl/${deviceId}/simulate-update-recovery`);
  }

  // ---------------------------------------------------------------- notifications / events
  async unreadCount(): Promise<number> {
    return (await this.get<{ unread: number }>("/api/notifications/unread-count")).unread;
  }

  async notificationsForEvent(eventId: string): Promise<NotificationItem[]> {
    const feed = await this.get<{ items: NotificationItem[] }>("/api/notifications?limit=100&offset=0");
    return feed.items.filter((n) => n.event?.id === eventId);
  }

  async openEventFor(entityId: string, eventType: string): Promise<EventEntry | undefined> {
    const page = await this.get<{ items: EventEntry[] }>("/api/dashboard/events/page?limit=100&offset=0&status=open");
    return page.items.find((e) => e.entity_id === entityId && e.event_type === eventType);
  }

  async event(eventId: string): Promise<EventEntry | undefined> {
    const page = await this.get<{ items: EventEntry[] }>("/api/dashboard/events/page?limit=100&offset=0");
    return page.items.find((e) => e.id === eventId);
  }
}
