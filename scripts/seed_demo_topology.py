"""
8A-2B-9: deterministický demo seed topologie pro management by exception. Jen DEV — nikdy produkce, bench, test, E2E.

    docker compose exec -T backend python - [--stores 150] [--gateways-per-store 2] [--devices-per-gw 30]
                                            [--products 300] [--seed 42] [--skip-delivery] < scripts/seed_demo_topology.py

Založí SAMOSTATNÝ tenant `demo-retail-<seed>` (prefix `demo-retail-` = poznatelný pro úklid) a v něm:

    prodejny × gateway × zařízení simulátoru (výchozí 150 × 2 × 30 = 9 000 ESL), katalog produktů s cenami,
    výchozí šablony (BASIC / PROMO), administrátora a jednoho store managera (první dvě prodejny)

Každé zařízení má produkt, takže po doručení má desired obsah. Obsah se doručuje STANDARDNÍM tokem
(create_update_job + process_update_job -> render -> hardware operace -> simulátor), ne přepsáním stavu.

Záměrně rozložený stav (výběr prodejen určuje `--seed`):
    * 5 % zařízení out-of-sync, soustředěných po celých gateway do několika prodejen: 2/3 z nich displej obsah
      nikdy nevykreslí (simulátor apply_probability = 0), 1/3 aktualizace trvale odmítá (always_fail)
    * 1 prodejna OFFLINE (obě gateway nedosažitelné) a 1 prodejna DEGRADED (jedna gateway nedosažitelná) — porucha
      simulátoru; práce za nimi čeká ve WAITING_CONNECTIVITY, health a incidenty doběhnou vyhodnocením health
    * 1 prodejna s clusterem nízké baterie (20 zařízení pod prahem)

DETERMINISMUS A IDEMPOTENCE: všechna ID jsou uuid5(pevný jmenný prostor, slug + druh + pořadí), názvy a hardware_id
jsou odvozené z pořadí. Řádky se vkládají s ON CONFLICT DO NOTHING a obsah se doručuje jen zařízením, která desired
obsah ještě nemají — druhý běh se stejnými parametry nic nepřidá (výpis `vloženo` = samé nuly). Větší parametry
topologii rozšíří.

Doporučení: při seedu nech zastavené celery_worker a celery_beat (minutové reconciliace by zakládaly joby souběžně
se seedem; nic by se nerozbilo, jen by seed trval déle). Úklid: stejným skriptem jako testovací residua —
    docker compose exec -T backend python - --dry-run|--apply --tenant-id <UUID tenantu> < scripts/dev_cleanup_test_residue.py
a potom `scripts/dev_simulator_gc.py` (stav simulátoru v Redisu).

Přihlášení: admin@demo.example / manager@demo.example, tenant `demo-retail-<seed>`, heslo = výchozí DEV heslo
(app.seed.DEV_ADMIN_PASSWORD). Žádné nové tajemství se nezakládá ani nevypisuje.

Pojistky (fail closed): ENVIRONMENT=development, databáze `esl_management` na hostu `db`.
"""
import argparse
import json
import math
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import make_url

from app.core.config import settings

NAMESPACE = uuid.UUID("8a2b9000-0000-4000-8000-00000000d3e0")
SLUG_PREFIX = "demo-retail-"
OUT_OF_SYNC_SHARE = 0.05
LOW_BATTERY_CLUSTER = 20
CITIES = ("Praha", "Brno", "Ostrava", "Plzeň", "Liberec", "Olomouc", "České Budějovice", "Hradec Králové", "Kladno", "Zlín")
# 8A-2B-11 (příprava z review 9B): region se plní PŘÍMO při seedu — stejná tabulka město -> kraj a stejné pravidlo
# (každá 25. prodejna podle názvu zůstává bez regionu = skupina „Nezařazeno“) jako scripts/seed_demo_regions.py,
# který zůstává jen pro data založená před touto změnou.
REGION_OF_CITY = {
    "Praha": "Hlavní město Praha", "Kladno": "Středočeský kraj", "Brno": "Jihomoravský kraj",
    "Ostrava": "Moravskoslezský kraj", "Plzeň": "Plzeňský kraj", "Liberec": "Liberecký kraj",
    "Olomouc": "Olomoucký kraj", "České Budějovice": "Jihočeský kraj", "Hradec Králové": "Královéhradecký kraj",
    "Zlín": "Zlínský kraj",
}
UNASSIGNED_EVERY = 25
NOUNS = ("Mléko", "Jogurt", "Máslo", "Sýr", "Chléb", "Rohlík", "Káva", "Čaj", "Čokoláda", "Sušenky", "Limonáda", "Voda",
         "Těstoviny", "Rýže", "Mouka", "Cukr", "Olej", "Kečup", "Müsli", "Tvaroh")


def say(message: str) -> None:
    print(f"[demo-seed] {message}", flush=True)


def refuse(message: str) -> None:
    print(f"[demo-seed] ODMÍTNUTO: {message}", file=sys.stderr, flush=True)
    sys.exit(3)


def uid(slug: str, kind: str, *parts) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, ":".join([slug, kind, *[str(part) for part in parts]]))


def chunks(rows: list, size: int):
    for start in range(0, len(rows), size):
        yield rows[start:start + size]


def insert_missing(db, table, rows: list[dict]) -> set:
    """Vloží řádky, které ještě neexistují (ON CONFLICT DO NOTHING). Vrací ID skutečně vložených."""
    inserted = set()
    for chunk in chunks(rows, 1000):
        inserted |= set(db.execute(pg_insert(table).on_conflict_do_nothing().returning(table.c.id), chunk).scalars())
    return inserted


def plan_faults(rng: random.Random, stores: int, gateways: int, per_gateway: int) -> dict:
    """Které prodejny / gateway ponesou záměrnou odchylku. Čistá funkce `--seed` a velikosti topologie."""
    order = list(range(stores))
    rng.shuffle(order)
    take = lambda: order.pop() if order else None  # noqa: E731
    plan = {"offline_store": take(), "degraded_store": take(), "low_battery_store": take(), "out_of_sync": []}
    target = round(stores * gateways * per_gateway * OUT_OF_SYNC_SHARE)
    while target > 0 and order:
        size = min(per_gateway, target)
        plan["out_of_sync"].append((order.pop(), size))    # prvních `size` zařízení na gateway 0 této prodejny
        target -= size
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description="8A-2B-9: demo seed topologie (jen DEV)")
    parser.add_argument("--stores", type=int, default=150)
    parser.add_argument("--gateways-per-store", type=int, default=2)
    parser.add_argument("--devices-per-gw", type=int, default=30)
    parser.add_argument("--products", type=int, default=300)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--chunk", type=int, default=300, help="zařízení na jeden update job při doručení obsahu")
    parser.add_argument("--skip-delivery", action="store_true", help="jen řádky topologie, obsah nedoručovat")
    args = parser.parse_args()
    if min(args.stores, args.gateways_per_store, args.devices_per_gw, args.products, args.chunk) < 1:
        refuse("všechny velikosti musí být kladné")

    url = make_url(settings.DATABASE_URL)
    if settings.ENVIRONMENT.strip().lower() != "development" or url.host != "db" or url.database != "esl_management":
        refuse(f"jen DEV (ENVIRONMENT=development, db/esl_management); je {settings.ENVIRONMENT}, {url.host}/{url.database}")

    import app.models  # noqa: F401
    from app import worker
    from app.adapters.esl.registry import get_adapter
    from app.core.security import hash_password
    from app.db.session import SessionLocal
    from app.hardware.simulator_topology import ensure_simulator_connection
    from app.models.auth import Permission, Role, RoleName, User
    from app.models.esl import ESLDevice, ESLStatus, SyncStatus
    from app.models.hardware import Gateway
    from app.models.product import Product
    from app.models.store import Store
    from app.models.tenant import Tenant
    from app.seed import ALL_PERMISSIONS, DEV_ADMIN_PASSWORD, ROLE_PERMISSION_MAP, ensure_default_templates
    from app.services import store_summary_service
    from app.services.esl_update_service import create_update_job, process_update_job

    started = time.perf_counter()
    slug = f"{SLUG_PREFIX}{args.seed}"
    rng = random.Random(args.seed)
    say(f"tenant {slug}: {args.stores} prodejen × {args.gateways_per_store} gateway × {args.devices_per_gw} zařízení = "
        f"{args.stores * args.gateways_per_store * args.devices_per_gw} ESL, {args.products} produktů, seed {args.seed}   "
        f"čas: {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
    db = SessionLocal()
    sim = get_adapter("simulator")
    inserted: dict = {}

    # ------------------------------------------------------------------ tenant, role, uživatelé, šablony
    tenant_id = uid(slug, "tenant")
    inserted["tenants"] = len(insert_missing(db, Tenant.__table__, [
        {"id": tenant_id, "name": f"Demo Retail {args.seed}", "slug": slug, "is_active": True}]))
    db.commit()
    tenant = db.get(Tenant, tenant_id)
    if tenant is None or tenant.slug != slug:
        refuse(f"tenant se slugem {slug} existuje s jiným ID — tento seed ho nezaložil")
    permissions = {}
    for code in ALL_PERMISSIONS:
        permission = db.query(Permission).filter(Permission.code == code).first()
        if permission is None:
            permission = Permission(code=code)
            db.add(permission)
            db.flush()
        permissions[code] = permission
    roles, inserted["roles"] = {}, 0
    for role_name, codes in ROLE_PERMISSION_MAP.items():
        role = db.query(Role).filter(Role.tenant_id == tenant_id, Role.name == role_name.value).first()
        if role is None:
            role = Role(id=uid(slug, "role", role_name.value), tenant_id=tenant_id, name=role_name.value)
            role.permissions = [permissions[code] for code in codes]
            db.add(role)
            inserted["roles"] += 1
        roles[role_name.value] = role
    db.commit()
    inserted["templates"] = len(ensure_default_templates(db, tenant))
    db.commit()
    cid = ensure_simulator_connection(db, tenant_id)
    db.commit()

    # ------------------------------------------------------------------ prodejny, gateway, produkty
    store_ids = [uid(slug, "store", index) for index in range(args.stores)]
    inserted["stores"] = len(insert_missing(db, Store.__table__, [{
        "id": store_ids[index], "tenant_id": tenant_id, "external_id": f"DEMO-{index + 1:03d}",
        "name": f"Demo prodejna {index + 1:03d}", "address": f"Demo ulice {index + 1}", "city": CITIES[index % len(CITIES)],
        "postal_code": f"{10000 + index * 37 % 80000:05d}", "is_active": True,
        "region": None if (index + 1) % UNASSIGNED_EVERY == 0 else REGION_OF_CITY.get(CITIES[index % len(CITIES)]),
    } for index in range(args.stores)]))
    gateway_id = lambda store, number: uid(slug, "gateway", store, number)  # noqa: E731
    inserted["gateways"] = len(insert_missing(db, Gateway.__table__, [{
        "id": gateway_id(store, number), "tenant_id": tenant_id, "store_id": store_ids[store], "provider_connection_id": cid,
        "name": f"GW-{store + 1:03d}-{chr(65 + number)}", "kind": "DEDICATED_GATEWAY", "lifecycle_status": "ACTIVE",
        "health_status": "UNKNOWN", "reported_capabilities": {}, "attributes": {}, "reported_metrics": {},
    } for store in range(args.stores) for number in range(args.gateways_per_store)]))
    product_ids = [uid(slug, "product", index) for index in range(args.products)]
    inserted["products"] = len(insert_missing(db, Product.__table__, [{
        "id": product_ids[index], "tenant_id": tenant_id, "external_erp_id": f"DEMO-P-{index + 1:04d}",
        "ean": f"859{args.seed % 1000:03d}{index + 1:07d}"[:13], "sku": f"DEMO-SKU-{index + 1:04d}",
        "name": f"{NOUNS[index % len(NOUNS)]} demo {index + 1:04d}", "short_name": f"{NOUNS[index % len(NOUNS)]} {index + 1:04d}",
        "description": "", "unit": "ks", "base_price": round(rng.uniform(9.9, 299.9), 1), "currency": "CZK", "custom_fields": {},
    } for index in range(args.products)]))
    db.commit()

    # ------------------------------------------------------------------ uživatelé
    password_hash = None
    inserted["users"] = 0
    for email, name, role, stores in (("admin@demo.example", "Demo administrátor", RoleName.TENANT_ADMIN.value, []),
                                      ("manager@demo.example", "Demo store manager", RoleName.STORE_MANAGER.value, store_ids[:2])):
        if db.query(User).filter(User.tenant_id == tenant_id, User.email == email).first() is None:
            password_hash = password_hash or hash_password(DEV_ADMIN_PASSWORD)
            user = User(id=uid(slug, "user", email), tenant_id=tenant_id, email=email, hashed_password=password_hash,
                        full_name=name, role_id=roles[role].id, is_active=True)
            user.stores = [db.get(Store, store_id) for store_id in stores]
            db.add(user)
            inserted["users"] += 1
    db.commit()

    # ------------------------------------------------------------------ zařízení
    devices = []   # (id, hardware_id, store index, gateway number, pořadí na gateway)
    for store in range(args.stores):
        for number in range(args.gateways_per_store):
            for position in range(args.devices_per_gw):
                devices.append((uid(slug, "device", store, number, position),
                                f"DEMO{args.seed}-{store + 1:03d}{chr(65 + number)}-{position + 1:03d}", store, number, position))
    new_devices = insert_missing(db, ESLDevice.__table__, [{
        "id": device_id, "tenant_id": tenant_id, "hardware_id": hardware_id, "serial_number": hardware_id,
        "manufacturer": "simulator", "model": "SIM-1", "firmware_version": "1.0.0", "adapter_type": "simulator",
        "display_width": 296, "display_height": 128, "display_colors": ["black", "white"],
        "capabilities": {"display": True, "colors": ["black", "white"], "battery": True}, "status": ESLStatus.UNKNOWN,
        "sync_status": SyncStatus.UNKNOWN, "applied_promo": False, "store_id": store_ids[store],
        "provider_connection_id": cid, "gateway_id": gateway_id(store, number),
        "assigned_product_id": product_ids[(store * 7 + number * 3 + position) % args.products],
    } for device_id, hardware_id, store, number, position in devices])
    inserted["devices"] = len(new_devices)
    db.commit()
    say(f"řádky topologie: vloženo {json.dumps(inserted, ensure_ascii=False)}   ({time.perf_counter() - started:.1f} s)")

    # ------------------------------------------------------------------ záměrné odchylky (simulátor)
    plan = plan_faults(rng, args.stores, args.gateways_per_store, args.devices_per_gw)
    by_place = {(store, number, position): (device_id, hardware_id) for device_id, hardware_id, store, number, position in devices}
    faults = {"stuck": 0, "always_fail": 0, "low_battery": 0, "offline_gateways": 0}
    for store, size in plan["out_of_sync"]:
        for position in range(size):
            device_id, hardware_id = by_place[(store, 0, position)]
            if device_id not in new_devices:
                continue                      # už jednou nastaveno — druhý běh stav simulátoru nemění
            if position < math.ceil(size * 2 / 3):
                sim.set_apply_probability(hardware_id, 0.0, connection_id=cid)
                faults["stuck"] += 1
            else:
                sim.set_always_fail(hardware_id, True, connection_id=cid)
                faults["always_fail"] += 1
    low_battery_devices = []
    if plan["low_battery_store"] is not None:
        for position in range(min(LOW_BATTERY_CLUSTER, args.devices_per_gw)):
            device_id, hardware_id = by_place[(plan["low_battery_store"], 0, position)]
            if device_id in new_devices:
                sim.set_battery(hardware_id, 5 + position % 8, connection_id=cid)
                low_battery_devices.append(device_id)
                faults["low_battery"] += 1
    offline_gateways = []
    if plan["offline_store"] is not None:
        offline_gateways += [gateway_id(plan["offline_store"], number) for number in range(args.gateways_per_store)]
    if plan["degraded_store"] is not None and args.gateways_per_store > 1:
        offline_gateways.append(gateway_id(plan["degraded_store"], 0))
    for gateway in offline_gateways:          # příznak je idempotentní — nastavuje se při každém běhu
        sim.set_gateway_online(cid, gateway, False)
    faults["offline_gateways"] = len(offline_gateways)
    name = lambda index: None if index is None else f"Demo prodejna {index + 1:03d}"  # noqa: E731
    say("plán odchylek: " + json.dumps({
        "offline": name(plan["offline_store"]), "degraded": name(plan["degraded_store"]),
        "low_battery": name(plan["low_battery_store"]), "out_of_sync": [name(store) for store, _size in plan["out_of_sync"]],
    }, ensure_ascii=False))
    say(f"simulátor nastaven (jen nová zařízení): {json.dumps(faults)}")

    # ------------------------------------------------------------------ doručení obsahu standardním tokem
    delivered = 0
    if not args.skip_delivery:
        pending = [row[0] for row in db.execute(text(
            "SELECT id FROM esl_devices WHERE tenant_id = :t AND desired_fingerprint IS NULL AND assigned_product_id IS NOT NULL "
            "ORDER BY hardware_id"), {"t": tenant_id})]
        db.rollback()
        say(f"doručení obsahu: {len(pending)} zařízení bez desired obsahu")
        for index, chunk in enumerate(chunks(pending, args.chunk)):
            job = create_update_job(db, tenant_id=tenant_id, device_ids=chunk, requested_by=None, reason="DEMO_SEED")
            process_update_job(db, job)
            db.expunge_all()
            delivered += len(chunk)
            if index % 5 == 4 or delivered == len(pending):
                say(f"  doručeno {delivered}/{len(pending)}   ({time.perf_counter() - started:.1f} s)")
        result: dict = {}
        for device_id in low_battery_devices:           # stav baterie se do DB dostane stejným pollem jako v provozu
            worker.poll_one_device(db, tenant_id, device_id, result)
            db.expunge_all()
        if low_battery_devices:
            say(f"poll clusteru nízké baterie: {len(low_battery_devices)} zařízení, chyb {result.get('errors', 0)}")

    # ------------------------------------------------------------------ první přepočet souhrnů + výpis
    recompute = store_summary_service.recompute(db)
    counts = {table: db.execute(text(f"SELECT count(*) FROM {table} WHERE tenant_id = :t"), {"t": tenant_id}).scalar()
              for table in ("stores", "gateways", "esl_devices", "products", "users", "esl_update_jobs", "hardware_operations",
                            "store_operational_summary")}
    states = dict(db.execute(text("SELECT display_sync_state, count(*) FROM esl_devices WHERE tenant_id = :t GROUP BY 1 ORDER BY 1"),
                             {"t": tenant_id}).all())
    operations = dict(db.execute(text("SELECT status, count(*) FROM hardware_operations WHERE tenant_id = :t GROUP BY 1 ORDER BY 1"),
                                 {"t": tenant_id}).all())
    db.rollback()
    db.close()
    say(f"tenant_id: {tenant_id}")
    say(f"vloženo v tomto běhu: {json.dumps(inserted, ensure_ascii=False)}, doručeno zařízením: {delivered}")
    say(f"počty v tenantu: {json.dumps(counts)}")
    say(f"stav obsahu zařízení: {json.dumps(states)}")
    say(f"hardware operace: {json.dumps(operations)}")
    say(f"přepočet souhrnů: {json.dumps(recompute)}")
    say(f"HOTOVO za {time.perf_counter() - started:.1f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
