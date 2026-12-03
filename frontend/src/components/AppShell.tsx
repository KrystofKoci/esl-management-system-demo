"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import { mutate as swrMutate } from "swr";
import { logout } from "@/lib/api";

const CHANGE_PASSWORD_PATH = "/change-password";
import { useCurrentUser } from "@/lib/useCurrentUser";
import NotificationBell from "@/components/NotificationBell";

const NAV_ITEMS = [
  { href: "/dashboard", label: "Dashboard" },
  // 8A-2B-9: výjimkový pohled na prodejny — čte ho každý ve svém store scope (backend GET /api/stores/summary).
  { href: "/store-status", label: "Stav prodejen" },
  { href: "/products", label: "Produkty" },
  { href: "/esl", label: "ESL zařízení" },
  { href: "/esl/assign", label: "Přiřadit ESL" },
  { href: "/templates", label: "Šablony" },
  // PROMO-3A6A: `promotion:read` mají všech 5 rolí (viz app/seed.py::ROLE_PERMISSION_MAP)
  // — na rozdíl od AUDIT_NAV_ITEM/ADMIN_NAV_ITEM níže proto NENÍ podmíněná, žádný
  // nový permission subsystem (zadání bod 4).
  { href: "/campaigns", label: "Kampaně" },
];

// RBAC frontend enforcement (audit-log fix): "Audit log" se v navigaci
// zobrazí jen rolím, které mají AUDIT_READ (viz app/seed.py::ROLE_PERMISSION_MAP)
// — TENANT_ADMIN/SUPER_ADMIN (backend bypass) a STORE_MANAGER. STORE_OPERATOR
// a READ_ONLY ho nevidí. Čistě UX vrstva, stejně jako ADMIN_NAV_ITEM níže —
// backend (require_permission(AUDIT_READ) v audit.py) je jediná skutečná
// autorita, viz claude/rbac-and-user-management-esl.md.
const AUDIT_NAV_ITEM = { href: "/audit", label: "Audit log" };
const AUDIT_ROLES = new Set(["SUPER_ADMIN", "TENANT_ADMIN", "STORE_MANAGER"]);

// RBAC frontend enforcement (chybějící ESL registration workflow — READ-ONLY
// audit nález): "Registrovat ESL" (POST /api/esl) vyžaduje backendově
// ESL_UPDATE (require_permission, viz app/api/routes/esl.py::create_device),
// kterou podle ROLE_PERMISSION_MAP (app/seed.py) mají VŠECHNY role KROMĚ
// READ_ONLY (ta má jen PRODUCT_READ) — stejná hranice jako existující
// `isReadOnly` z useCurrentUser, použitá stejně jako akční tlačítka
// v esl/[id]/page.tsx. Čistě UX vrstva, backend zůstává jedinou autoritou.
const ESL_REGISTER_NAV_ITEM = { href: "/esl/register", label: "Registrovat ESL" };

// RBAC frontend enforcement (spec bod A6/B5): "Uživatelé" se v navigaci
// zobrazí JEN adminům (backend to navíc nezávisle vynucuje přes
// require_permission(USER_MANAGE) na /api/users — toto je čistě UX vrstva,
// ne bezpečnostní hranice, viz claude/rbac-and-user-management-esl.md).
const ADMIN_NAV_ITEM = { href: "/admin/users", label: "Uživatelé" };

// QA audit finding (integrations frontend/backend permission mismatch): "ERP
// integrace" byla v navigaci pro VŠECHNY role, i když GET /api/integrations
// vyžaduje INTEGRATION_MANAGE, kterou podle ROLE_PERMISSION_MAP (app/seed.py)
// mají jen SUPER_ADMIN/TENANT_ADMIN — stejná dvojice jako `isAdmin` níže.
// Žádná nová permission množina se nezavádí, jen se použije existující `isAdmin`
// stejně jako u ADMIN_NAV_ITEM — čistě UX vrstva, backend zůstává jedinou autoritou.
const INTEGRATIONS_NAV_ITEM = { href: "/integrations", label: "ERP integrace" };

// STORE-UI-2: správa prodejen a location hierarchie — STORE_WRITE mají podle
// ROLE_PERMISSION_MAP (app/seed.py) jen SUPER_ADMIN/TENANT_ADMIN, proto stejná
// `isAdmin` podmínka jako u INTEGRATIONS/ADMIN_NAV_ITEM. Čistě UX vrstva —
// backend (require_permission(STORE_WRITE) + require_store_access) je autorita.
const STORES_NAV_ITEM = { href: "/stores", label: "Prodejny" };

export default function AppShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname();
  const router = useRouter();
  const [ready, setReady] = useState(false);
  const { isAdmin, isReadOnly, role, user, isLoading: meLoading } = useCurrentUser();
  const canViewAudit = !!role && AUDIT_ROLES.has(role);
  // 8A-2B-9B: "Stav prodejen" (seznam prodejen) má smysl jen pro pohled oblasti a sítě; uživatel s jednou
  // prodejnou (nebo žádnou) má vše na dashboardu. Čistě UX — API je store-scoped tak jako tak.
  const hideStoreStatus = user?.dashboard_mode === "STORE" || user?.dashboard_mode === "EMPTY";
  const navItems = [
    ...NAV_ITEMS.filter((item) => !(hideStoreStatus && item.href === "/store-status")),
    ...(!isReadOnly ? [ESL_REGISTER_NAV_ITEM] : []),
    ...(canViewAudit ? [AUDIT_NAV_ITEM] : []),
    // E2E-2: prodejny ČTE každý, komu je backend zpřístupní (store-scoped role jen své);
    // zápis na stránce řídí can("store:write").
    STORES_NAV_ITEM,
    ...(isAdmin ? [INTEGRATIONS_NAV_ITEM, ADMIN_NAV_ITEM] : []),
  ];

  useEffect(() => {
    const token = localStorage.getItem("access_token");
    if (!token) {
      router.replace("/login");
    } else {
      setReady(true);
    }
  }, [router]);

  // SEC-PROD-3: po admin resetu hesla backend pustí jen změnu hesla — UI uživatele přesměruje.
  const mustChangePassword = !!user?.must_change_password && pathname !== CHANGE_PASSWORD_PATH;
  useEffect(() => {
    if (mustChangePassword) router.replace(CHANGE_PASSWORD_PATH);
  }, [mustChangePassword, router]);

  async function handleLogout() {
    // SEC-PROD-3: server-side revokace session; lokální tokeny se smažou vždy (i při chybě sítě).
    await logout();
    // Vyčistí SWR cache pro "/api/auth/me" (bez refetch — token je pryč,
    // request by stejně skončil 401): jinak by po přihlášení JINÉHO uživatele
    // mohla AppShell na okamžik znovu zamountnout se starou cache položkou
    // předchozího účtu, než doběhne fresh fetch pro nový token.
    swrMutate("/api/auth/me", undefined, false);
    router.push("/login");
  }

  if (!ready || mustChangePassword) return null;

  return (
    <div className="flex min-h-screen">
      <aside className="flex w-56 flex-col border-r border-gray-200 bg-white">
        <div className="border-b border-gray-100 px-5 py-5">
          <div className="text-sm font-semibold text-brand-600">ESL Management</div>
          <div className="text-xs text-gray-400">Demo Retail</div>
        </div>
        <NotificationBell />
        <nav className="flex-1 space-y-1 px-3 py-4">
          {navItems.map((item) => (
            <Link
              key={item.href}
              href={item.href}
              className={`block rounded-lg px-3 py-2 text-sm font-medium ${
                pathname?.startsWith(item.href)
                  ? "bg-brand-50 text-brand-700"
                  : "text-gray-600 hover:bg-gray-50"
              }`}
            >
              {item.label}
            </Link>
          ))}
        </nav>
        <div className="border-t border-gray-100 px-3 py-4">
          {/* Identita přihlášeného uživatele (jméno/e-mail/role) — vždy ze
              skutečné session (GET /api/auth/me přes useCurrentUser), nikdy
              natvrdo zadané. meLoading zabraňuje bliknutí prázdna/chyby, než
              se první fetch po přihlášení dokončí. */}
          <div className="mb-3 px-2">
            {meLoading ? (
              <p className="text-xs text-gray-400">Načítám…</p>
            ) : user ? (
              <>
                <p className="truncate text-sm font-medium text-gray-800" title={user.full_name || user.email}>
                  {user.full_name || user.email}
                </p>
                <p className="truncate text-xs text-gray-500" title={user.email}>
                  {user.email}
                </p>
                <p className="mt-0.5 text-xs font-medium text-brand-600">{user.role}</p>
              </>
            ) : null}
          </div>
          <Link
            href={CHANGE_PASSWORD_PATH}
            className="block w-full rounded-lg px-3 py-2 text-left text-sm text-gray-500 hover:bg-gray-50"
          >
            Změnit heslo
          </Link>
          <Link
            href="/account/security"
            className="block w-full rounded-lg px-3 py-2 text-left text-sm text-gray-500 hover:bg-gray-50"
          >
            Dvoufázové ověření
          </Link>
          <button
            onClick={handleLogout}
            className="w-full rounded-lg px-3 py-2 text-left text-sm text-gray-500 hover:bg-gray-50"
          >
            Odhlásit se
          </button>
        </div>
      </aside>
      <main className="flex-1 overflow-y-auto p-8">{children}</main>
    </div>
  );
}
