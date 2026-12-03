"""
PERF-1: deterministický generátor SYNTETICKÝCH benchmark dat (NEPRODUKČNÍ).

    python -m perf.seed --devices 10000 [--seed 42] [--events 10000] [--audit 50000]
                        [--job-history 3] [--search-products 0] [--reset]

Běží VÝHRADNĚ v izolovaném stacku `esl-bench` (perf/guard.py — fail closed: ENVIRONMENT=benchmark,
marker ESL_BENCH_STACK, DB `esl_bench`@`db-bench`, Redis `redis-bench`, Alembic head, jen `bench-*`
tenanti). `--reset` = TRUNCATE aplikačních tabulek + FLUSHALL bench Redis — guard se ověřuje PŘED tím.

Rozložení (seed-deterministické, viz README "Synthetic dataset design"):
- 8 aktivních tenantů se šikmým rozdělením zařízení (40/20/12/8/8/6/4/2 %) + 4 prázdní tenanti,
- prodejny ~ 500 ESL (± 50 %), lokační strom 4 oddělení × 5 uliček × 5 regálů × N pozic,
- katalog ~ 1,2 × ESL tenantu (+100), realistické názvy/EAN/SKU, 3 % produktů s ERP promocí,
- BASIC/PROMO šablony přes `ensure_default_templates` + 2 CUSTOM; 3 % zařízení s pevnou šablonou,
- zařízení: 92 % s produktem, 2 % bez prodejny, 3 % offline, 3 % baterie < 15 %, 2 % v hysterezi,
  stav sync ~ 90 % IN_SYNC / 4 % OUT_OF_SYNC (0,5 % "zaseklé" apply_probability=0) / zbytek UNKNOWN,
  1 % trvale odmítá update (always_fail); barvy displeje B/W 60 %, BWR 25 %, BWRY 15 %,
- kampaně na tenant: 1 aktivní (25 % prodejen × 5 % katalogu), 1 budoucí, 2 skončené, 1 zrušená, 2 drafty,
- historie: job/job_items (--job-history na zařízení), system_events (--events), audit_logs (--audit),
  in-app notifikace, refresh sessions, integrace + historie synchronizací,
- `applied_fingerprint`/`desired_price` "napriméované" přes kanonický `resolve_render_decision`
  (stav jako po úspěšném posledním updatu), simulator stav v Redis konzistentní s DB.
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
import uuid
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from perf import guard

TENANT_WEIGHTS = [0.40, 0.20, 0.12, 0.08, 0.08, 0.06, 0.04, 0.02]
EMPTY_TENANTS = 4
BENCH_PASSWORD = "Bench-Password-2026!"  # jen izolovaný benchmark stack, NIKDY produkce

_BRANDS = ["Madeta", "Olma", "Kofola", "Rajec", "Hamé", "Vitana", "Orion", "Opavia", "Tatra", "Pilsner",
           "Bohemia", "Figaro", "Jihlavanka", "Zott", "Hollandia", "Penam", "Albert", "Clever", "Lidl", "Globus"]
_NOUNS = ["mléko", "jogurt", "máslo", "sýr eidam", "chléb", "rohlík", "káva mletá", "čaj", "čokoláda",
          "sušenky", "limonáda", "minerální voda", "pivo", "víno", "šunka", "salám", "párky", "těstoviny",
          "rýže", "mouka", "cukr", "olej", "kečup", "hořčice", "müsli", "ovesné vločky", "brambůrky",
          "zmrzlina", "pizza", "tvaroh", "smetana", "vejce", "prací gel", "šampon", "zubní pasta"]
_ADJ = ["polotučné", "plnotučné", "light", "bio", "bez laktózy", "jahodový", "bílý", "celozrnný",
        "hořká", "mléčná", "perlivá", "neperlivá", "světlé", "tmavé", "uzený", "pikantní", "classic", "premium"]
_SIZES = ["100 g", "150 g", "250 g", "500 g", "1 kg", "0,5 l", "1 l", "1,5 l", "2 l", "6 ks", "10 ks"]


def _uuid(rng: random.Random) -> uuid.UUID:
    return uuid.UUID(int=rng.getrandbits(128), version=4)


def _ean13(n: int) -> str:
    body = f"859{n:09d}"[:12]
    digits = [int(c) for c in body]
    checksum = (10 - (sum(digits[0::2]) + 3 * sum(digits[1::2])) % 10) % 10
    return body + str(checksum)


def _chunks(rows: list, size: int = 5000):
    for i in range(0, len(rows), size):
        yield rows[i:i + size]


def _bulk(db, model, rows: list[dict]) -> None:
    from sqlalchemy import insert

    table = model.__table__ if hasattr(model, "__table__") else model
    for chunk in _chunks(rows):
        db.execute(insert(table), chunk)


def reset(db) -> None:
    from sqlalchemy import text

    from app.adapters.esl import simulator

    tables = [r[0] for r in db.execute(text(
        "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename <> 'alembic_version'"))]
    db.execute(text("TRUNCATE " + ", ".join(f'"{t}"' for t in tables) + " RESTART IDENTITY CASCADE"))
    db.commit()
    simulator._redis_client.flushall()
    print(f"[bench-seed] reset: TRUNCATE {len(tables)} tabulek + FLUSHALL bench Redis", flush=True)


def _log(msg: str, t0: float) -> None:
    print(f"[bench-seed] {time.perf_counter() - t0:7.1f}s  {msg}", flush=True)


def _event(rng, tenant_id, store_id, device_id, etype, severity, message, when, resolved) -> dict:
    return {"id": _uuid(rng), "tenant_id": tenant_id, "timestamp": when, "event_type": etype, "severity": severity,
            "entity_type": "ESLDevice", "entity_id": str(device_id), "store_id": store_id, "message": message,
            "is_resolved": resolved, "resolved_at": when + timedelta(minutes=30) if resolved else None, "payload": None}


def seed(db, *, devices: int, rng_seed: int, events: int, audit: int, job_history: int,
         search_products: int) -> dict:
    from sqlalchemy import text

    from app.adapters.esl import simulator as sim_module
    from app.adapters.esl.simulator import _VirtualDevice, device_state_key, hardware_index_key
    from app.hardware.simulator_topology import ensure_default_gateway, simulator_connection_id, simulator_gateway_id
    from app.core.security import hash_password
    from app.models.audit import AuditAction, AuditLog, SystemEvent
    from app.models.auth import Permission, RefreshSession, Role, User, user_stores
    from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
    from app.models.esl import (
        ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem,
        JobStatus, SyncStatus, TemplateRole,
    )
    from app.models.integration import Integration, IntegrationSync, IntegrationType, SyncStatusEnum
    from app.models.notification import NotificationDelivery
    from app.models.product import Product, ProductPrice, Promotion, PriceSource
    from app.models.store import Aisle, Department, Shelf, ShelfPosition, Store
    from app.models.tenant import Tenant
    from app.seed import ALL_PERMISSIONS, ROLE_PERMISSION_MAP, ensure_default_templates
    from app.services.esl_update_service import RenderDecisionFailed, resolve_render_decision

    t0 = time.perf_counter()
    rng = random.Random(rng_seed)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    if db.execute(text("SELECT count(*) FROM tenants")).scalar():
        guard.refuse(["benchmark DB není prázdná — použij --reset"])

    # ---------------------------------------------------------------- tenanti, role
    perms = {}
    for code in ALL_PERMISSIONS:
        p = Permission(code=code, description=code)
        db.add(p)
        perms[code] = p
    db.flush()

    per_tenant = [int(round(devices * w)) for w in TENANT_WEIGHTS]
    per_tenant[0] += devices - sum(per_tenant)
    tenants = []
    for i in range(len(TENANT_WEIGHTS) + EMPTY_TENANTS):
        t = Tenant(id=_uuid(rng), slug=f"bench-t{i}", name=f"Bench Tenant {i}", is_active=True)
        db.add(t)
        tenants.append(t)
    db.flush()
    roles = {}
    for t in tenants:
        for role_name, codes in ROLE_PERMISSION_MAP.items():
            r = Role(id=_uuid(rng), tenant_id=t.id, name=role_name.value)
            r.permissions = [perms[c] for c in codes]
            db.add(r)
            roles[(t.id, role_name.value)] = r
    db.commit()
    _log(f"{len(tenants)} tenantů, role", t0)

    for t in tenants:
        ensure_default_templates(db, t)
    db.commit()
    basic_elements = db.execute(text(
        "SELECT v.elements FROM esl_template_versions v JOIN esl_templates t ON t.id=v.template_id "
        "WHERE t.role='BASIC' LIMIT 1")).scalar()
    custom_templates: dict[uuid.UUID, list[uuid.UUID]] = {}
    for t in tenants:
        for k in range(2):
            tpl = ESLTemplate(id=_uuid(rng), tenant_id=t.id, name=f"Vlastní {k + 1}", role=TemplateRole.CUSTOM.value,
                              display_width=296, display_height=128, is_active=True)
            db.add(tpl)
            db.flush()
            db.add(ESLTemplateVersion(id=_uuid(rng), tenant_id=t.id, template_id=tpl.id, version=1,
                                      elements=basic_elements, is_published=True))
            custom_templates.setdefault(t.id, []).append(tpl.id)
    db.commit()
    _log("šablony (BASIC/PROMO přes ensure_default_templates + 2 CUSTOM na tenant)", t0)

    # ---------------------------------------------------------------- prodejny + lokace
    store_rows, dept_rows, aisle_rows, shelf_rows, pos_rows = [], [], [], [], []
    stores_by_tenant: dict[uuid.UUID, list[tuple[uuid.UUID, int, list[uuid.UUID]]]] = {}
    for ti, t in enumerate(tenants):
        n_dev = per_tenant[ti] if ti < len(per_tenant) else 0
        n_stores = max(1, math.ceil(n_dev / 500)) if n_dev else 1
        weights = [rng.uniform(0.5, 1.5) for _ in range(n_stores)]
        sizes = [int(n_dev * w / sum(weights)) for w in weights]
        sizes[0] += n_dev - sum(sizes)
        lst = []
        for si, size in enumerate(sizes):
            sid = _uuid(rng)
            store_rows.append({"id": sid, "tenant_id": t.id, "external_id": f"S{ti:02d}{si:03d}",
                               "name": f"Bench prodejna {ti}-{si:03d}", "address": f"Ulice {si}",
                               "city": rng.choice(["Praha", "Brno", "Ostrava", "Plzeň", "Kladno", "Olomouc"]),
                               "postal_code": "11000", "is_active": True})
            positions = []
            per_shelf = max(1, math.ceil(size / 100))
            for d in range(4):
                did = _uuid(rng)
                dept_rows.append({"id": did, "tenant_id": t.id, "store_id": sid, "name": f"Oddělení {d + 1}"})
                for a in range(5):
                    aid = _uuid(rng)
                    aisle_rows.append({"id": aid, "tenant_id": t.id, "department_id": did, "name": f"Ulička {a + 1}"})
                    for s in range(5):
                        shid = _uuid(rng)
                        shelf_rows.append({"id": shid, "tenant_id": t.id, "aisle_id": aid, "name": f"Regál {s + 1}"})
                        for p in range(per_shelf):
                            pid = _uuid(rng)
                            pos_rows.append({"id": pid, "tenant_id": t.id, "shelf_id": shid, "label": f"Pozice {p + 1:02d}"})
                            positions.append(pid)
            lst.append((sid, size, positions))
        stores_by_tenant[t.id] = lst
    _bulk(db, Store, store_rows)
    _bulk(db, Department, dept_rows)
    _bulk(db, Aisle, aisle_rows)
    _bulk(db, Shelf, shelf_rows)
    _bulk(db, ShelfPosition, pos_rows)
    db.commit()
    _log(f"{len(store_rows)} prodejen, {len(pos_rows)} pozic", t0)

    # ---------------------------------------------------------------- produkty, ERP promoce, cenová historie
    product_rows, promo_rows, price_rows = [], [], []
    catalog: dict[uuid.UUID, list[tuple[uuid.UUID, float]]] = {}
    ean_counter = 0
    for ti, t in enumerate(tenants):
        n_dev = per_tenant[ti] if ti < len(per_tenant) else 0
        n_products = int(n_dev * 1.2) + 100
        lst = []
        for i in range(n_products):
            ean_counter += 1
            pid = _uuid(rng)
            price = round(rng.uniform(9.9, 499.9), 1) + 0.09 if rng.random() < 0.7 else round(rng.uniform(5, 200), 2)
            price = round(price, 2)
            name = f"{rng.choice(_BRANDS)} {rng.choice(_NOUNS)} {rng.choice(_ADJ)} {rng.choice(_SIZES)}"
            has_unit = rng.random() < 0.5
            product_rows.append({
                "id": pid, "tenant_id": t.id, "external_erp_id": f"ERP-{ti}-{i:07d}", "ean": _ean13(ean_counter),
                "sku": f"SKU-{ti}-{i:06d}", "name": name, "short_name": name[:40], "description": "",
                "unit": "ks", "base_price": price, "currency": "CZK",
                "unit_price": round(price * rng.uniform(1, 4), 2) if has_unit else None,
                "unit_price_unit": "1 kg" if has_unit else None, "custom_fields": {},
            })
            lst.append((pid, price))
            if rng.random() < 0.03:
                active = rng.random() < 0.5
                starts = now - timedelta(days=rng.randint(1, 20)) if active else now - timedelta(days=rng.randint(40, 90))
                promo_rows.append({
                    "id": _uuid(rng), "tenant_id": t.id, "product_id": pid,
                    "promo_price": round(price * rng.uniform(0.7, 0.9), 2),
                    "starts_at": starts, "ends_at": starts + timedelta(days=rng.randint(21, 30)), "is_active": True,
                })
            if rng.random() < 0.3:
                price_rows.append({
                    "id": _uuid(rng), "tenant_id": t.id, "product_id": pid, "old_price": round(price * 1.1, 2),
                    "new_price": price, "currency": "CZK", "effective_from": now - timedelta(days=rng.randint(1, 60)),
                    "source": PriceSource.ERP, "changed_at": now - timedelta(days=rng.randint(1, 60)), "is_applied": True,
                })
        catalog[t.id] = lst
    _bulk(db, Product, product_rows)
    _bulk(db, Promotion, promo_rows)
    _bulk(db, ProductPrice, price_rows)
    db.commit()
    _log(f"{len(product_rows)} produktů, {len(promo_rows)} ERP promocí, {len(price_rows)} cenových změn", t0)

    # ---------------------------------------------------------------- uživatelé (1 bcrypt hash pro všechny)
    pw_hash = hash_password(BENCH_PASSWORD)
    user_rows, user_store_rows = [], []
    users_by_tenant: dict[uuid.UUID, list[uuid.UUID]] = {}
    for ti, t in enumerate(tenants):
        ids: list[uuid.UUID] = []

        def add_user(email, role, store_ids=(), _t=t, _ids=ids):
            uid = _uuid(rng)
            user_rows.append({"id": uid, "tenant_id": _t.id, "email": email, "hashed_password": pw_hash,
                              "full_name": email.split("@")[0], "is_active": True,
                              "role_id": roles[(_t.id, role)].id, "must_change_password": False})
            for sid in store_ids:
                user_store_rows.append({"user_id": uid, "store_id": sid})
            _ids.append(uid)

        add_user(f"admin@t{ti}.bench", "TENANT_ADMIN")
        add_user(f"admin2@t{ti}.bench", "TENANT_ADMIN")
        for si, (sid, _size, _pos) in enumerate(stores_by_tenant[t.id]):
            add_user(f"manager{si}@t{ti}.bench", "STORE_MANAGER", [sid])
            add_user(f"operator{si}a@t{ti}.bench", "STORE_OPERATOR", [sid])
            add_user(f"operator{si}b@t{ti}.bench", "STORE_OPERATOR", [sid])
            add_user(f"readonly{si}@t{ti}.bench", "READ_ONLY", [sid])
        users_by_tenant[t.id] = ids
    _bulk(db, User, user_rows)
    _bulk(db, user_stores, user_store_rows)
    session_rows = []
    for uid_row in user_rows:
        for k in range(rng.randint(1, 4)):
            created = now - timedelta(days=rng.randint(0, 40))
            revoked = created + timedelta(hours=8) if k else None
            session_rows.append({"id": _uuid(rng), "tenant_id": uid_row["tenant_id"], "user_id": uid_row["id"],
                                 "current_jti_hash": f"{rng.getrandbits(256):064x}", "rotation_count": rng.randint(0, 50),
                                 "created_at": created, "expires_at": created + timedelta(days=14),
                                 "last_used_at": created, "revoked_at": revoked,
                                 "revocation_reason": "LOGOUT" if revoked else None})
    _bulk(db, RefreshSession, session_rows)
    db.commit()
    _log(f"{len(user_rows)} uživatelů, {len(session_rows)} refresh sessions", t0)

    # ---------------------------------------------------------------- zařízení
    device_rows = []
    sim_state: dict[str, dict] = {}
    for ti, t in enumerate(tenants):
        cat = catalog[t.id]
        for si, (sid, size, positions) in enumerate(stores_by_tenant[t.id]):
            products_for_store = rng.sample(cat, min(size, len(cat))) if size else []
            for i in range(size):
                hw = f"BENCH-{ti}-{si:03d}-{i:05d}"
                assigned = rng.random() < 0.92
                storeless = rng.random() < 0.02
                pid = products_for_store[i % len(products_for_store)][0] if assigned else None
                colors_roll = rng.random()
                colors = ["black", "white"] if colors_roll < 0.6 else (
                    ["black", "white", "red"] if colors_roll < 0.85 else ["black", "white", "red", "yellow"])
                online = rng.random() >= 0.03
                battery_roll = rng.random()
                battery = rng.randint(3, 14) if battery_roll < 0.03 else (
                    rng.randint(15, 19) if battery_roll < 0.05 else rng.randint(20, 100))
                big = rng.random() < 0.1
                did = _uuid(rng)
                device_rows.append({
                    "id": did, "tenant_id": t.id, "hardware_id": hw, "mac_address": None, "serial_number": hw,
                    "manufacturer": "simulator", "model": "SIM-1", "firmware_version": "1.0.0",
                    "adapter_type": "simulator", "display_width": 400 if big else 296, "display_height": 300 if big else 128,
                    "display_colors": colors, "capabilities": {"display": True, "colors": colors, "battery": True},
                    "battery_percentage": battery, "signal_strength": rng.randint(-90, -40),
                    "last_seen": now - timedelta(minutes=rng.randint(0, 10)),
                    "status": (ESLStatus.OFFLINE if not online else ESLStatus.LOW_BATTERY if battery < 15 else ESLStatus.ONLINE),
                    "store_id": None if storeless else sid,
                    # 8A-2B-3: systémová topologie simulátoru (řádky connection/gateway se zakládají níže).
                    "provider_connection_id": simulator_connection_id(t.id),
                    "gateway_id": None if storeless else simulator_gateway_id(sid),
                    "shelf_position_id": None if storeless else positions[i % len(positions)],
                    "assigned_product_id": pid,
                    "assigned_template_id": rng.choice(custom_templates[t.id]) if (assigned and rng.random() < 0.03) else None,
                    "desired_price": None, "actual_price": None,
                    "sync_status": SyncStatus.UNKNOWN, "applied_promo": False,
                })
                sim_state[hw] = {"online": online, "battery": battery, "sync_roll": rng.random(),
                                 "always_fail": rng.random() < 0.01}
    for t in tenants:
        for sid, _size, _positions in stores_by_tenant[t.id]:
            ensure_default_gateway(db, t.id, sid)  # založí i connection tenantu
    _bulk(db, ESLDevice, device_rows)
    db.commit()
    _log(f"{len(device_rows)} zařízení", t0)

    # ---------------------------------------------------------------- kampaně
    camp_rows, camp_store_rows, camp_item_rows = [], [], []
    for ti, t in enumerate(tenants[:len(TENANT_WEIGHTS)]):
        store_ids = [s[0] for s in stores_by_tenant[t.id]]
        cat = catalog[t.id]
        promo_tpl = db.execute(text("SELECT id FROM esl_templates WHERE tenant_id=:t AND role='PROMO' LIMIT 1"),
                               {"t": t.id}).scalar()
        plans = [("aktivní", "SCHEDULED", now - timedelta(days=2), now + timedelta(days=5), 0.25, 0.05),
                 ("budoucí", "SCHEDULED", now + timedelta(days=3), now + timedelta(days=10), 0.5, 0.05),
                 ("skončená A", "SCHEDULED", now - timedelta(days=30), now - timedelta(days=20), 0.5, 0.05),
                 ("skončená B", "SCHEDULED", now - timedelta(days=15), now - timedelta(days=8), 0.5, 0.05),
                 ("zrušená", "CANCELLED", now - timedelta(days=1), now + timedelta(days=6), 0.3, 0.03),
                 ("draft 1", "DRAFT", now + timedelta(days=7), now + timedelta(days=14), 0.3, 0.03),
                 ("draft 2", "DRAFT", now + timedelta(days=8), now + timedelta(days=15), 0.3, 0.03)]
        for name, status, starts, ends, store_share, product_share in plans:
            cid = _uuid(rng)
            camp_rows.append({"id": cid, "tenant_id": t.id, "name": f"Kampaň {name} t{ti}", "status": status,
                              "starts_at": starts, "ends_at": ends, "background": rng.choice(["YELLOW", "RED", "WHITE"]),
                              "template_id": promo_tpl if rng.random() < 0.5 else None, "display_options": {},
                              "source": "MANUAL", "version": 1,
                              "scheduled_at": starts - timedelta(days=1) if status == "SCHEDULED" else None,
                              "cancelled_at": now - timedelta(hours=5) if status == "CANCELLED" else None})
            for sid in rng.sample(store_ids, max(1, int(len(store_ids) * store_share))):
                camp_store_rows.append({"tenant_id": t.id, "campaign_id": cid, "store_id": sid})
            for pid, price in rng.sample(cat, max(1, int(len(cat) * product_share))):
                camp_item_rows.append({"id": _uuid(rng), "tenant_id": t.id, "campaign_id": cid, "product_id": pid,
                                       "promo_price": round(price * rng.uniform(0.6, 0.9), 2)})
    _bulk(db, PromotionCampaign, camp_rows)
    _bulk(db, PromotionCampaignStore, camp_store_rows)
    _bulk(db, PromotionCampaignItem, camp_item_rows)
    db.commit()
    _log(f"{len(camp_rows)} kampaní ({len(camp_store_rows)} store vazeb, {len(camp_item_rows)} položek)", t0)

    # ---------------------------------------------------------------- priming: desired/applied stav přes kanonický resolver
    primed = failed = 0
    device_info: dict[uuid.UUID, tuple] = {}
    for offset in range(0, len(device_rows), 2000):
        batch = db.query(ESLDevice).order_by(ESLDevice.id).offset(offset).limit(2000).all()
        product_ids = {d.assigned_product_id for d in batch if d.assigned_product_id}
        products = {p.id: p for p in db.query(Product).filter(Product.id.in_(product_ids)).all()} if product_ids else {}
        pipe = sim_module._redis_client.pipeline(transaction=False)
        for d in batch:
            st = sim_state[d.hardware_id]
            confirmed = None
            if d.assigned_product_id:
                try:
                    pricing, _tv, _bg, fingerprint = resolve_render_decision(
                        db, d.tenant_id, d, products[d.assigned_product_id], now=now)
                    desired = float(pricing.effective_price)
                    d.desired_price = desired
                    d.applied_fingerprint = fingerprint
                    d.applied_promo = pricing.promo_active
                    primed += 1
                    if st["sync_roll"] < 0.90:
                        confirmed = desired
                    elif st["sync_roll"] < 0.94:
                        confirmed = round(desired + 1.0, 2)
                except RenderDecisionFailed:
                    failed += 1
            d.actual_price = confirmed
            if not st["online"] or confirmed is None:
                d.sync_status = SyncStatus.UNKNOWN
            elif d.desired_price is not None and confirmed == float(d.desired_price):
                d.sync_status = SyncStatus.IN_SYNC
            else:
                d.sync_status = SyncStatus.OUT_OF_SYNC
            vdev = _VirtualDevice(
                hardware_id=d.hardware_id, battery_percentage=st["battery"], signal_strength=d.signal_strength,
                online=st["online"], last_seen=now.isoformat(), pending_price=confirmed, confirmed_price=confirmed,
                confirmed_at=now.isoformat() if confirmed is not None else None,
                always_fail=st["always_fail"],
                apply_probability=0.0 if (0.935 <= st["sync_roll"] < 0.94) else 1.0,
            )
            pipe.set(device_state_key(d.provider_connection_id, d.hardware_id), json.dumps(asdict(vdev)))
            pipe.set(hardware_index_key(d.hardware_id), str(d.provider_connection_id))
            device_info[d.id] = (d.tenant_id, d.store_id, d.hardware_id, d.status, d.battery_percentage,
                                 d.assigned_product_id)
        db.commit()
        pipe.execute()
        for obj in [*batch, *products.values()]:
            db.expunge(obj)
    _log(f"priming: {primed} zařízení s fingerprintem, {failed} config chyb, simulator stav v Redis", t0)

    # ---------------------------------------------------------------- historie jobů / renderů
    device_list = list(device_info.items())
    job_rows, item_rows, render_rows = [], [], []
    reasons = ["MANUAL", "ERP_SYNC", "PROMOTION_LIFECYCLE", "CAMPAIGN_LIFECYCLE", "ASSIGNMENT", "AUTO_RECONCILIATION"]
    for tenant in tenants:
        t_devices = [did for did, v in device_list if v[0] == tenant.id]
        for _round in range(job_history):
            rng.shuffle(t_devices)
            for start in range(0, len(t_devices), 50):
                group = t_devices[start:start + 50]
                jid = _uuid(rng)
                when = now - timedelta(days=rng.uniform(1, 90))
                any_failed = False
                for did in group:
                    failed_item = rng.random() < 0.05
                    any_failed |= failed_item
                    item_rows.append({"id": _uuid(rng), "tenant_id": tenant.id, "job_id": jid, "esl_device_id": did,
                                      "status": JobStatus.FAILED if failed_item else JobStatus.SUCCESS,
                                      "attempts": 3 if failed_item else 1, "max_attempts": 3,
                                      "last_error": "Zařízení odmítlo aktualizaci" if failed_item else None,
                                      "completed_at": when + timedelta(seconds=30),
                                      "created_at": when, "updated_at": when + timedelta(seconds=30)})
                job_rows.append({"id": jid, "tenant_id": tenant.id, "status": JobStatus.FAILED if any_failed else JobStatus.SUCCESS,
                                 "requested_at": when, "completed_at": when + timedelta(seconds=30),
                                 "reason": rng.choice(reasons), "created_at": when, "updated_at": when})
    if device_list:
        import io

        from PIL import Image

        from app.services.render_service import image_to_base64

        buf = io.BytesIO()
        Image.new("RGB", (296, 128), (255, 255, 255)).save(buf, format="PNG")
        render_b64 = image_to_base64(buf.getvalue())
        tv_by_tenant = dict(db.execute(text(
            "SELECT DISTINCT ON (v.tenant_id) v.tenant_id, v.id FROM esl_template_versions v "
            "JOIN esl_templates t ON t.id = v.template_id WHERE t.role='BASIC' ORDER BY v.tenant_id, v.version DESC")).all())
        for did, (tid, _sid, _hw, _st, _bat, pid) in device_list:
            if pid is not None:
                render_rows.append({"id": _uuid(rng), "tenant_id": tid, "esl_device_id": did,
                                    "template_version_id": tv_by_tenant[tid], "product_id": pid,
                                    "image_format": "PNG", "image_base64": render_b64, "rendered_data": {"seed": True}})
    _bulk(db, ESLUpdateJob, job_rows)
    _bulk(db, ESLUpdateJobItem, item_rows)
    _bulk(db, ESLRender, render_rows)
    db.commit()
    _log(f"historie: {len(job_rows)} jobů, {len(item_rows)} položek, {len(render_rows)} renderů", t0)

    # ---------------------------------------------------------------- aktivní incidenty (stav po předchozím pollu)
    event_rows = []
    for did, (tid, sid, hw, status, battery, _pid) in device_list:
        if status == ESLStatus.OFFLINE:
            event_rows.append(_event(rng, tid, sid, did, "ESL_OFFLINE", "WARNING", f"ESL {hw} je offline", now, False))
        elif battery is not None and battery < 15:
            event_rows.append(_event(rng, tid, sid, did, "LOW_BATTERY", "WARNING", f"ESL {hw} má nízkou baterii ({battery} %)", now, False))
    active_events = len(event_rows)
    event_types = [("ESL_OFFLINE", "WARNING", 0.2), ("DEVICE_ONLINE_RECOVERED", "INFO", 0.2), ("LOW_BATTERY", "WARNING", 0.1),
                   ("BATTERY_RECOVERED", "INFO", 0.1), ("UPDATE_FAILED", "CRITICAL", 0.15),
                   ("UPDATE_RETRY_EXHAUSTED", "CRITICAL", 0.1), ("PRICE_MISMATCH", "WARNING", 0.1), ("DEVICE_RECOVERED", "INFO", 0.05)]
    type_weights = [w for *_x, w in event_types]
    for _ in range(events):
        did, (tid, sid, hw, _st, _bat, _pid) = device_list[rng.randrange(len(device_list))]
        etype, severity, _w = rng.choices(event_types, weights=type_weights)[0]
        when = now - timedelta(days=rng.uniform(0.1, 90))
        row = _event(rng, tid, sid, did, etype, severity, f"ESL {hw}: {etype.lower()} (historie)", when, True)
        if etype == "UPDATE_RETRY_EXHAUSTED":
            row["payload"] = {"job_item_id": str(_uuid(rng)), "attempts": 3, "max_attempts": 3}
        event_rows.append(row)
    _bulk(db, SystemEvent, event_rows)
    db.commit()
    _log(f"{active_events} aktivních incidentů + {events} historických eventů", t0)

    # ---------------------------------------------------------------- in-app notifikace k incidentům
    admin_by_tenant = {t.id: users_by_tenant[t.id][:2] for t in tenants}
    notif_rows = []
    for ev in event_rows:
        if ev["severity"] == "INFO":
            continue
        for uid in admin_by_tenant[ev["tenant_id"]]:
            notif_rows.append({"id": _uuid(rng), "tenant_id": ev["tenant_id"], "user_id": uid,
                               "system_event_id": ev["id"], "store_id": ev["store_id"], "channel": "IN_APP",
                               "category": "DEVICE_HEALTH", "severity": ev["severity"], "kind": "INCIDENT",
                               "title": ev["event_type"], "dedupe_key": f"inapp:{ev['id']}:{uid}", "event_count": 1,
                               "status": "SENT", "attempts": 0, "max_attempts": 5,
                               "created_at": ev["timestamp"], "updated_at": ev["timestamp"], "sent_at": ev["timestamp"],
                               "read_at": ev["timestamp"] if ev["is_resolved"] else None})
    _bulk(db, NotificationDelivery, notif_rows)
    db.commit()
    _log(f"{len(notif_rows)} in-app notifikací", t0)

    # ---------------------------------------------------------------- audit log (append-only historie)
    audit_actions = [(AuditAction.ESL_UPDATE_SUCCEEDED, 0.35), (AuditAction.ESL_UPDATE_REQUESTED, 0.2),
                     (AuditAction.ESL_UPDATE_FAILED, 0.12), (AuditAction.LOGIN, 0.1), (AuditAction.PRICE_CHANGED, 0.08),
                     (AuditAction.ESL_ASSIGNED, 0.05), (AuditAction.ERP_SYNC_STARTED, 0.03),
                     (AuditAction.ERP_SYNC_FINISHED, 0.03), (AuditAction.CAMPAIGN_UPDATED, 0.02), (AuditAction.USER_UPDATED, 0.02)]
    a_weights = [w for _a, w in audit_actions]
    audit_rows = []
    for _ in range(audit):
        did, (tid, sid, _hw, _st, _bat, _pid) = device_list[rng.randrange(len(device_list))]
        action = rng.choices(audit_actions, weights=a_weights)[0][0]
        audit_rows.append({"id": _uuid(rng), "tenant_id": tid, "timestamp": now - timedelta(days=rng.uniform(0, 90)),
                           "user_id": None, "user_display_name": "SYSTEM", "action": action, "entity_type": "ESLDevice",
                           "entity_id": str(did), "store_id": sid,
                           "source": rng.choice(["MANUAL", "ERP_SYNC", "AUTO_RECONCILIATION"]),
                           "success": action != AuditAction.ESL_UPDATE_FAILED,
                           "details": {"stage": "confirmed_by_readback", "job_id": str(_uuid(rng)), "attempt": 1}})
    _bulk(db, AuditLog, audit_rows)
    db.commit()
    _log(f"{len(audit_rows)} audit záznamů", t0)

    # ---------------------------------------------------------------- integrace + historie synchronizací
    integ_rows, sync_rows = [], []
    for t in tenants:
        iid = _uuid(rng)
        integ_rows.append({"id": iid, "tenant_id": t.id, "name": "Bench ERP (Mock)", "type": IntegrationType.MOCK,
                           "config": {}, "is_active": True, "max_auto_price_change_percent": 50.0})
        for k in range(60):
            started = now - timedelta(hours=12 * k)
            sync_rows.append({"id": _uuid(rng), "tenant_id": t.id, "integration_id": iid, "started_at": started,
                              "ended_at": started + timedelta(seconds=40), "status": SyncStatusEnum.SUCCESS,
                              "imported_products": 100, "updated_products": 10, "created_products": 0,
                              "deleted_products": 0, "price_changes": 5, "errors": 0,
                              "error_details": [], "flagged_price_changes": []})
    _bulk(db, Integration, integ_rows)
    _bulk(db, IntegrationSync, sync_rows)
    db.commit()

    if search_products:
        seed_search_catalog(db, rng, search_products, pw_hash=pw_hash)
        _log(f"search tenant: {search_products} produktů", t0)

    db.commit()
    db.connection().exec_driver_sql("ANALYZE")
    db.commit()
    _log("ANALYZE hotovo", t0)
    return {"devices": len(device_rows), "tenants": len(tenants), "stores": len(store_rows),
            "products": len(product_rows), "users": len(user_rows), "campaigns": len(camp_rows),
            "events": len(event_rows), "audit": len(audit_rows), "job_items": len(item_rows),
            "seed_seconds": round(time.perf_counter() - t0, 1), "rng_seed": rng_seed}


def seed_search_catalog(db, rng: random.Random, count: int, *, pw_hash: str | None = None) -> None:
    """Samostatný tenant `bench-search` s `count` produkty (product-search benchmark 10k/50k/100k)."""
    from sqlalchemy import text

    from app.core.security import hash_password
    from app.models.auth import Permission, Role, User
    from app.models.product import Product
    from app.models.tenant import Tenant
    from app.seed import ROLE_PERMISSION_MAP

    tenant = db.query(Tenant).filter(Tenant.slug == "bench-search").first()
    if tenant is None:
        tenant = Tenant(id=_uuid(rng), slug="bench-search", name="Bench Search", is_active=True)
        db.add(tenant)
        db.flush()
        perms = {p.code: p for p in db.query(Permission).all()}
        admin_codes = next(codes for role, codes in ROLE_PERMISSION_MAP.items() if role.value == "TENANT_ADMIN")
        role = Role(id=_uuid(rng), tenant_id=tenant.id, name="TENANT_ADMIN")
        role.permissions = [perms[c] for c in admin_codes]
        db.add(role)
        db.flush()
        db.add(User(id=_uuid(rng), tenant_id=tenant.id, email="admin@search.bench",
                    hashed_password=pw_hash or hash_password(BENCH_PASSWORD), full_name="search admin",
                    role_id=role.id, is_active=True, must_change_password=False))
        db.commit()
    existing = db.execute(text("SELECT count(*) FROM products WHERE tenant_id=:t"), {"t": tenant.id}).scalar()
    rows = []
    for i in range(existing, count):
        name = f"{rng.choice(_BRANDS)} {rng.choice(_NOUNS)} {rng.choice(_ADJ)} {rng.choice(_SIZES)}"
        rows.append({"id": _uuid(rng), "tenant_id": tenant.id, "external_erp_id": f"SRCH-{i:08d}",
                     "ean": _ean13(900_000_000 + i), "sku": f"SRCH-SKU-{i:08d}", "name": name, "short_name": name[:40],
                     "description": "", "unit": "ks", "base_price": round(rng.uniform(5, 500), 2), "currency": "CZK",
                     "custom_fields": {}})
    _bulk(db, Product, rows)
    db.commit()
    db.connection().exec_driver_sql("ANALYZE products")
    db.commit()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="PERF-1 benchmark seed (jen izolovaný stack esl-bench)")
    parser.add_argument("--devices", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--events", type=int, default=5000, help="historické (vyřešené) system_events")
    parser.add_argument("--audit", type=int, default=20000, help="historické audit_logs")
    parser.add_argument("--job-history", type=int, default=3, help="historických job_items na zařízení")
    parser.add_argument("--search-products", type=int, default=0)
    parser.add_argument("--reset", action="store_true", help="TRUNCATE bench DB + FLUSHALL bench Redis před seedem")
    parser.add_argument("--search-only", action="store_true", help="jen doplní/rozšíří tenant bench-search")
    args = parser.parse_args(argv)

    guard.enforce()  # konfigurace PŘED jakýmkoliv připojením
    from app.db.session import SessionLocal
    import app.models  # noqa: F401

    db = SessionLocal()
    try:
        guard.enforce(db)  # skutečně připojená DB
        if args.search_only:
            seed_search_catalog(db, random.Random(args.seed + 1), args.search_products)
            print(json.dumps({"search_products": args.search_products}))
            return 0
        if args.reset:
            reset(db)
        summary = seed(db, devices=args.devices, rng_seed=args.seed, events=args.events, audit=args.audit,
                       job_history=args.job_history, search_products=args.search_products)
    finally:
        db.close()
    print(json.dumps(summary, indent=2, default=str), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except guard.BenchRefused as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(3)
