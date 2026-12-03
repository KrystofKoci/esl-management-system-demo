"""8A-2B-12A: inventura API — metoda, cesta, požadované oprávnění, práce s objektem podle ID. Jen čte kód.

    docker compose exec -T backend python - < scripts/security_inventory.py            # tabulka (Markdown)

Oprávnění se čte ze závislostí routy (`require_permission`); `auth` = jen přihlášený uživatel (kontrola role nebo
store scope je v těle handleru), `public` = bez přihlášení (login, refresh, logout, health, inbox s podpisem HMAC).
"""
import re

from app.core.deps import get_current_user
from app.core.route_table import api_routes
from app.main import app


def access_of(route) -> str:
    codes, authenticated, stack = set(), False, list(route.dependant.dependencies)
    while stack:
        dependant = stack.pop()
        call = dependant.call
        if call is get_current_user:
            authenticated = True
        for cell in getattr(call, "__closure__", None) or ():
            value = cell.cell_contents
            if isinstance(value, str) and re.fullmatch(r"[a-z_]+:[a-z_]+|[A-Z_]{3,}", value):
                codes.add(value)
        stack.extend(dependant.dependencies)
    return ", ".join(sorted(codes)) if codes else ("auth" if authenticated else "public")


def inventory() -> list[dict]:
    rows = []
    for route in api_routes(app):
        params = re.findall(r"{([^}:]+)", route.path)
        for method in sorted(route.methods - {"HEAD", "OPTIONS"}):
            rows.append({"method": method, "path": route.path, "access": access_of(route),
                         "object_ids": [p for p in params if p.endswith("_id") or p in ("source",)], "name": route.name})
    return sorted(rows, key=lambda row: (row["path"], row["method"]))


if __name__ == "__main__":
    rows = inventory()
    print("| metoda | cesta | oprávnění | objekt podle ID |\n|---|---|---|---|")
    for row in rows:
        print(f"| {row['method']} | `{row['path']}` | {row['access']} | {', '.join(row['object_ids']) or '—'} |")
    with_ids = [row for row in rows if row["object_ids"]]
    print(f"\nCelkem {len(rows)} endpointů, z toho {len(with_ids)} s ID objektu, "
          f"{sum(row['access'] == 'public' for row in rows)} veřejných, {sum(row['access'] == 'auth' for row in rows)} jen s přihlášením.")
