import useSWR from "swr";
import { apiFetch } from "@/lib/api";
import { CurrentUser } from "@/types";

const fetcher = (path: string) => apiFetch<CurrentUser>(path);

/**
 * RBAC frontend enforcement (spec bod A6): jediné místo, odkud kterákoliv
 * stránka zjišťuje roli přihlášeného uživatele — `/api/auth/me` (existující
 * endpoint, viz backend/app/api/routes/auth.py, dosud frontendem nevyužívaný).
 * SWR cachuje podle klíče, takže volání z více komponent (AppShell, jednotlivé
 * stránky) NEZNAMENÁ víc HTTP requestů.
 *
 * DŮLEŽITÉ: toto je jen UX vrstva (skrytí/disable tlačítek) — backend permission
 * check (`require_permission`) zůstává jedinou skutečnou autoritou, viz
 * claude/rbac-and-user-management-esl.md.
 */
export function useCurrentUser() {
  const { data, error, isLoading } = useSWR("/api/auth/me", fetcher);
  return {
    user: data,
    role: data?.role,
    isAdmin: data?.role === "TENANT_ADMIN" || data?.role === "SUPER_ADMIN",
    isReadOnly: data?.role === "READ_ONLY",
    // E2E-2: jediný frontend dotaz na oprávnění — stejné permission kódy jako backend
    // require_permission (PermissionCode), žádná druhá RBAC matice.
    can: (permission: string) => !!data?.permissions?.includes(permission),
    isLoading,
    error,
  };
}
