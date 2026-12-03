"""8A-2B-9B: demo data pro seskupení dashboardu — kraj (region) prodejen tenantu demo-retail-*.

    docker compose exec -T backend python - < scripts/seed_demo_regions.py            # dry-run (výchozí)
    docker compose exec -T -e APPLY=1 backend python - < scripts/seed_demo_regions.py # zápis

Deterministické a idempotentní: region se odvodí z města prodejny (pevná tabulka město -> kraj); každá 25.
prodejna (podle názvu) zůstane záměrně bez regionu, aby byla vidět skupina „Nezařazeno“. Druhé spuštění nic
nemění. Dotýká se VÝHRADNĚ tenantů se slugem demo-retail-* (nikdy demo), jen sloupce stores.region; nic nemaže.
Skutečné dělení sítě dodá Demo Retail (8A-3) — tohle je jen demo.
"""
import os

from sqlalchemy import text

from app.db.session import SessionLocal

REGION_OF_CITY = {
    "Praha": "Hlavní město Praha", "Kladno": "Středočeský kraj", "Brno": "Jihomoravský kraj",
    "Ostrava": "Moravskoslezský kraj", "Plzeň": "Plzeňský kraj", "Liberec": "Liberecký kraj",
    "Olomouc": "Olomoucký kraj", "České Budějovice": "Jihočeský kraj", "Hradec Králové": "Královéhradecký kraj",
    "Zlín": "Zlínský kraj",
}
UNASSIGNED_EVERY = 25
apply = os.environ.get("APPLY") == "1"
db = SessionLocal()
tenants = db.execute(text("SELECT id, slug FROM tenants WHERE slug LIKE 'demo-retail-%' ORDER BY slug")).all()
assert all(slug.startswith("demo-retail-") for _id, slug in tenants)
for tenant_id, slug in tenants:
    stores = db.execute(text("SELECT id, name, city, region FROM stores WHERE tenant_id = :t ORDER BY name, id"),
                        {"t": tenant_id}).all()
    changes = []
    for index, store in enumerate(stores, start=1):
        wanted = None if index % UNASSIGNED_EVERY == 0 else REGION_OF_CITY.get(store.city)
        if store.region != wanted:
            changes.append((store.id, wanted))
    summary = {}
    for index, store in enumerate(stores, start=1):
        wanted = None if index % UNASSIGNED_EVERY == 0 else REGION_OF_CITY.get(store.city)
        summary[wanted or "Nezařazeno"] = summary.get(wanted or "Nezařazeno", 0) + 1
    print(f"[regions] {slug}: prodejen={len(stores)} změn={len(changes)} mode={'apply' if apply else 'dry-run'} "
          f"rozdělení={dict(sorted(summary.items()))}")
    if apply and changes:
        db.execute(text("UPDATE stores SET region = :r WHERE id = :id AND tenant_id = :t"),
                   [{"r": region, "id": store_id, "t": tenant_id} for store_id, region in changes])
        db.commit()
db.rollback()
db.close()
