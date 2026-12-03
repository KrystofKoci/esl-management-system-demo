// PROMO-3A6B: Campaign UX-only capability derivation.
//
// `useCurrentUser().isReadOnly` (src/lib/useCurrentUser.ts) means ONLY the
// `READ_ONLY` role. But Campaign write/schedule requires `promotion:write`/
// `promotion:schedule` (backend `app/seed.py::ROLE_PERMISSION_MAP`), which
// STORE_OPERATOR does NOT have — it only gets `promotion:read`, same as
// READ_ONLY. Reusing `isReadOnly` for Campaign UI would therefore wrongly
// show mutation buttons to STORE_OPERATOR. This is a SEPARATE, explicit set,
// same pattern as `AUDIT_ROLES`/`STORE_SCOPED_ROLE_NAMES` elsewhere in this
// codebase (AppShell.tsx, admin/users/page.tsx).
//
// THIS IS UX GATING ONLY — hides/disables buttons that the backend would
// reject anyway. It is NEVER a security boundary and never determines
// whether a specific mutation on a specific Campaign will actually succeed
// (e.g. a STORE_MANAGER may pass this check yet still get a 403 from the
// backend for a campaign whose stores aren't fully within their scope —
// see PROMO-3A5 zadání bod 13 "mixed-scope"). `require_permission`/
// `can_mutate_campaign` on the backend remain the sole authority.
const CAMPAIGN_WRITE_ROLES = new Set(["SUPER_ADMIN", "TENANT_ADMIN", "STORE_MANAGER"]);

export function canWriteCampaigns(role: string | undefined): boolean {
  return !!role && CAMPAIGN_WRITE_ROLES.has(role);
}
