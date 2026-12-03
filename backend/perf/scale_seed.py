"""
8A-SCALE-1: deterministický generátor dat pro zátěžový test (JEN izolovaný stack esl-scale).

    python -m perf.scale_seed --devices 50000 [--stores 150] [--products 3000] [--seed 1]

Do PRÁZDNÉ databáze (po migraci) založí tenant `scale-1`:
  * 150 prodejen, střídavě 2 a 3 gateway (375 gateway), cenovky rovnoměrně po prodejnách a gateway,
  * sortiment 3 000 produktů s údaji o balení; každá prodejna vede jeho část, takže stejný produkt je na cenovkách
    v desítkách prodejen (sdílené rendery),
  * ~10 % produktů v akci (ERP promoce) s historií ceny starší než 30 dní -> sleva je doložitelná,
  * zákonné náležitosti ZAPNUTÉ (kratší znění věty), šablony s náležitostmi,
  * simulátor: latence gateway 200–2000 ms (log-rovnoměrně, pevná pro gateway — viz LATENCY), 0,5 % cenovek
    trvale odmítá aktualizaci (každá 200.).
Nic nedoručuje: první doručení je scénář S1. Všechna ID jsou uuid5 z (seed, druh, pořadí) — stejné parametry dávají
stejná data. Zapisuje /results/<N>/manifest.json. Pojistka: perf.scale_guard (jen esl-scale, jen tenanti scale-*).
"""
import argparse
import json
import math
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import insert, text

from perf import scale_guard

NAMESPACE = uuid.UUID("8a5ca1e0-0000-4000-8000-000000000001")
TENANT_SLUG = "scale-1"
LATENCY = {"min_ms": 200, "max_ms": 2000, "distribution": "log-uniform per gateway (fixed for the gateway)"}
FAIL_EVERY = 200                    # každá 200. cenovka trvale odmítá aktualizaci = 0,5 %
PROMO_EVERY = 10                    # každý 10. produkt je v akci = ~10 % cenovek
# (název, kategorie, množství balení, jednotka)
ASSORTMENT = (("Mléko", "mléčné", "1", "l"), ("Jogurt", "mléčné", "150", "g"), ("Máslo", "mléčné", "250", "g"),
              ("Sýr", "mléčné", "100", "g"), ("Chléb", "pečivo", "500", "g"), ("Káva", "nápoje", "250", "g"),
              ("Čokoláda", "cukrovinky", "100", "g"), ("Limonáda", "nápoje", "1.5", "l"), ("Mouka", "trvanlivé", "1", "kg"),
              ("Rýže", "trvanlivé", "500", "g"), ("Olej", "trvanlivé", "1", "l"), ("Těstoviny", "trvanlivé", "500", "g"))
CONFIG = {"reference_wording": "SHORT", "perishable_categories": ["pečivo"]}


def uid(*parts) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, "|".join(str(part) for part in parts))


def _bulk(db, table, rows: list[dict], size: int = 5000) -> None:
    for start in range(0, len(rows), size):
        db.execute(insert(table), rows[start:start + size])


def gateways_of(store: int) -> int:
    return 3 if store % 2 == 0 else 2


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--devices", type=int, required=True)
    parser.add_argument("--stores", type=int, default=150)
    parser.add_argument("--products", type=int, default=3000)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args(argv)
    scale_guard.enforce()

    from app.adapters.esl.registry import get_adapter
    from app.core.security import hash_password
    from app.db.session import SessionLocal
    from app.hardware.simulator_topology import ensure_simulator_connection
    from app.models.auth import Permission, Role, RoleName, User
    from app.models.esl import ESLDevice, ESLStatus, SyncStatus
    from app.models.hardware import Gateway
    from app.models.product import Product, Promotion
    from app.models.store import Store
    from app.models.tenant import Tenant
    from app.seed import ALL_PERMISSIONS, ensure_default_templates, publish_compliance_templates
    from app.services import price_compliance_service

    started, rng, now = time.perf_counter(), random.Random(args.seed), datetime.now(timezone.utc)
    db = SessionLocal()
    scale_guard.enforce(db, allow_empty=True)
    if db.execute(text("SELECT count(*) FROM tenants")).scalar():
        print("[scale-seed] databáze není prázdná — generátor běží jen nad čerstvým stackem", file=sys.stderr)
        return 2
    tenant_id = uid(args.seed, "tenant")
    db.add(Tenant(id=tenant_id, name="Scale test", slug=TENANT_SLUG, is_active=True))
    db.flush()
    role = Role(id=uid(args.seed, "role"), tenant_id=tenant_id, name=RoleName.TENANT_ADMIN.value)
    role.permissions = [Permission(code=code) for code in ALL_PERMISSIONS]
    db.add(role)
    db.add(User(id=uid(args.seed, "admin"), tenant_id=tenant_id, email="admin@scale.test", full_name="Scale admin",
                hashed_password=hash_password(uuid.uuid4().hex), role_id=role.id, is_active=True))
    db.commit()
    tenant = db.get(Tenant, tenant_id)
    ensure_default_templates(db, tenant)
    publish_compliance_templates(db, tenant)
    cid = ensure_simulator_connection(db, tenant_id)
    db.commit()

    # --- prodejny, gateway, produkty ---------------------------------------------------------------------
    store_ids = [uid(args.seed, "store", index) for index in range(args.stores)]
    _bulk(db, Store.__table__, [{
        "id": store_ids[index], "tenant_id": tenant_id, "external_id": f"SC-{index + 1:03d}", "name": f"Scale prodejna {index + 1:03d}",
        "address": "", "city": f"Město {index % 30 + 1:02d}", "region": f"Kraj {index % 10 + 1:02d}", "postal_code": "",
        "is_active": True, "dispatch_mode": "LIVE",
    } for index in range(args.stores)])
    gateways = [(store, number, uid(args.seed, "gateway", store, number))
                for store in range(args.stores) for number in range(gateways_of(store))]
    _bulk(db, Gateway.__table__, [{
        "id": gateway_id, "tenant_id": tenant_id, "store_id": store_ids[store], "provider_connection_id": cid,
        "name": f"GW-{store + 1:03d}-{chr(65 + number)}", "kind": "DEDICATED_GATEWAY", "lifecycle_status": "ACTIVE",
        "health_status": "UNKNOWN", "reported_capabilities": {}, "attributes": {}, "reported_metrics": {},
    } for store, number, gateway_id in gateways])
    product_ids = [uid(args.seed, "product", index) for index in range(args.products)]
    products = []
    for index in range(args.products):
        noun, category, quantity, unit = ASSORTMENT[index % len(ASSORTMENT)]
        products.append({
            "id": product_ids[index], "tenant_id": tenant_id, "external_erp_id": f"SC-P-{index + 1:05d}",
            "ean": f"8597{index + 1:09d}", "sku": f"SC-{index + 1:05d}", "name": f"{noun} scale {index + 1:05d}",
            "short_name": "", "description": "", "unit": "ks", "currency": "CZK", "custom_fields": {},
            "base_price": Decimal(str(round(rng.uniform(19.9, 299.9), 1))), "category": category,
            "package_quantity": Decimal(quantity), "package_unit": unit, "price_per_unit": False,
        })
    _bulk(db, Product.__table__, products)
    promos = [product for index, product in enumerate(products) if index % PROMO_EVERY == 0]
    _bulk(db, Promotion.__table__, [{
        "id": uid(args.seed, "promo", product["id"]), "tenant_id": tenant_id, "product_id": product["id"], "is_active": True,
        "promo_price": (product["base_price"] * Decimal("0.8")).quantize(Decimal("0.1")),
        "starts_at": now - timedelta(days=2), "ends_at": now + timedelta(days=60),
    } for product in promos])
    db.commit()

    # --- cenovky: rovnoměrně po prodejnách a jejich gateway; prodejna vede souvislý výřez sortimentu ---------
    per_store = [args.devices // args.stores + (1 if store < args.devices % args.stores else 0) for store in range(args.stores)]
    by_store = {}
    for store, number, gateway_id in gateways:
        by_store.setdefault(store, []).append(gateway_id)
    step = max(1, args.products // args.stores)
    devices, failing = [], []
    for store in range(args.stores):
        for position in range(per_store[store]):
            index = len(devices)
            hardware_id = f"SC{args.seed}-{store + 1:03d}-{position + 1:05d}"
            devices.append({
                "id": uid(args.seed, "device", store, position), "tenant_id": tenant_id, "hardware_id": hardware_id,
                "serial_number": hardware_id, "manufacturer": "simulator", "model": "SIM-1", "firmware_version": "1.0.0",
                "adapter_type": "simulator", "display_width": 296, "display_height": 128, "display_colors": ["black", "white"],
                "capabilities": {"display": True, "colors": ["black", "white"], "battery": True},
                "status": ESLStatus.UNKNOWN, "sync_status": SyncStatus.UNKNOWN, "applied_promo": False,
                "store_id": store_ids[store], "provider_connection_id": cid,
                "gateway_id": by_store[store][position % len(by_store[store])],
                "assigned_product_id": product_ids[(store * step + position) % args.products],
            })
            if index % FAIL_EVERY == FAIL_EVERY - 1:
                failing.append(hardware_id)
    _bulk(db, ESLDevice.__table__, devices)
    db.commit()
    # Historie ceny starší než 30 dní pro každou dvojici (prodejna, produkt) s cenovkou: slevy jsou doložitelné.
    db.execute(text(
        "INSERT INTO selling_price_history (tenant_id, store_id, product_id, price, currency, valid_from, source, is_promo, origin) "
        "SELECT DISTINCT d.tenant_id, d.store_id, d.assigned_product_id, p.base_price, 'CZK', CAST(:at AS timestamptz), 'BASE', false, 'DEMO' "
        "FROM esl_devices d JOIN products p ON p.id = d.assigned_product_id"), {"at": now - timedelta(days=90)})
    db.commit()
    price_compliance_service.configure(db, tenant_id, enabled=True, config=CONFIG, source="SCALE_SEED")

    # --- simulátor: latence gateway a trvale selhávající cenovky -------------------------------------------
    sim = get_adapter("simulator")
    low, high = math.log(LATENCY["min_ms"]), math.log(LATENCY["max_ms"])
    latencies = []
    for _store, _number, gateway_id in gateways:
        latency = int(round(math.exp(rng.uniform(low, high))))
        sim.set_gateway_latency(cid, gateway_id, latency)
        latencies.append(latency)
    for hardware_id in failing:
        sim.set_always_fail(hardware_id, True, connection_id=cid)
    latencies.sort()
    manifest = {
        "params": vars(args), "tenant": TENANT_SLUG, "tenant_id": str(tenant_id), "connection_id": str(cid),
        "stores": args.stores, "gateways": len(gateways), "devices": len(devices), "products": args.products,
        "promo_products": len(promos), "always_fail_devices": len(failing), "labels_per_product": round(len(devices) / args.products, 1),
        "latency_ms": {**LATENCY, "p50": latencies[len(latencies) // 2], "mean": round(sum(latencies) / len(latencies)),
                       "p95": latencies[int(len(latencies) * 0.95)]},
        "compliance": CONFIG, "generated_at": now.isoformat(), "seconds": round(time.perf_counter() - started, 1),
    }
    db.close()
    directory = os.path.join(os.environ.get("BENCH_RESULTS_DIR", "/results"), str(args.devices))
    os.makedirs(directory, exist_ok=True)
    with open(os.path.join(directory, "manifest.json"), "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=1, ensure_ascii=False)
    print("[scale-seed] " + json.dumps(manifest, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        from perf import guard
        if isinstance(exc, guard.BenchRefused):
            print(str(exc), file=sys.stderr)
            sys.exit(3)
        raise
