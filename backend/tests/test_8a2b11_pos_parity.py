"""
8A-2B-11 — porovnání s pokladnou a důkaz ceny na regálu.
ZDROJ CEN (CSV, simulovaná pokladna) · CENOVÁ PARITA (všechny vložené rozdíly a nic navíc, zaokrouhlení) · REGÁL ×
POKLADNA (okno nesouladu) · INCIDENT (jen LIVE, jen přechod přes práh, auto-resolve) · KONSTANTNÍ SQL · SOUHRN A API ·
SHELF_PRICE_HISTORY (zápis při potvrzení, přežije GC, append-only, export, retence)
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11_pos_parity.py -v`
"""
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.core.config import settings
from app.main import app
from app.models.audit import AuditAction, AuditLog, SystemEvent
from app.models.auth import RoleName
from app.models.esl import ESLDevice, JobStatus
from app.models.notification import NotificationDelivery
from app.models.pos import PosComparisonRun, PosPrice, PosPriceDifference
from app.models.product import Product
from app.models.shelf_price import ShelfPriceHistory
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.models.tenant import Tenant
from app.services import pos_comparison_service as comparison
from app.services import pos_price_source, price_evidence_service, store_mode_lookup, store_mode_service, store_summary_service
from app.worker import poll_one_device
from test_8a2b5_display_state import _update, world  # noqa: F401 — sdílená fixtura a pomocníci
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
EAN = "8590000011{:03d}"


def _now() -> datetime:
    return datetime.now(timezone.utc)


@pytest.fixture(autouse=True)
def _fresh_mode_hint():
    store_mode_lookup.invalidate()
    yield
    store_mode_lookup.invalidate()


@pytest.fixture()
def shop(db, world):  # noqa: F811
    """Prodejna (external_id) se šesti produkty (EAN, ceny 10,90 … 60,90), každý na jedné cenovce s desired cenou."""
    world.store.external_id = f"S11-{uuid.uuid4().hex[:6]}"
    world.product.ean = EAN.format(99)
    products, devices = [], []
    for index in range(6):
        product = _product(db, world.tenant, base_price=Decimal(f"{(index + 1) * 10}.90"), name=f"P11 {index}")
        product.ean = EAN.format(index)
        device = _business_device(db, world.tenant, product=product, store=world.store)
        device.desired_price, device.desired_changed_at = float(product.base_price), _now() - timedelta(hours=1)
        products.append(product)
        devices.append(device)
    db.commit()
    world.products, world.devices, world.ext = products, devices, world.store.external_id
    return world


def _run(db, world, **kwargs) -> dict:
    db.rollback()
    return comparison.run_for_tenant(db, world.tenant.id, origin="MANUAL", **kwargs)


def _open(db, world, kind: str | None = None) -> set:
    query = db.query(PosPriceDifference).filter(
        PosPriceDifference.tenant_id == world.tenant.id, PosPriceDifference.resolved_at.is_(None)).populate_existing()
    if kind:
        query = query.filter(PosPriceDifference.kind == kind)
    return {(row.kind, row.category, row.product_code) for row in query}


def _pos(db, world, ean: str, price: str, valid_from: datetime, store=None) -> None:
    db.add(PosPrice(tenant_id=world.tenant.id, store_id=(store or world.store).id, product_code=ean, price=Decimal(price),
                    valid_from=valid_from, source="CSV",
                    product_id=db.query(Product.id).filter(Product.tenant_id == world.tenant.id, Product.ean == ean).scalar()))
    db.commit()


def _simulated(db, world, differences: list, **config) -> None:
    pos_price_source.configure_source(db, world.tenant.id, "SIMULATED", {"differences": differences, **config})


# ============================================================================================ ZDROJ CEN

def test_csv_import_parses_rejects_bad_rows_and_is_idempotent(db, shop):
    body = (chr(0xFEFF) + "store_external_id;ean;price;valid_from\n"      # BOM se toleruje
            f"{shop.ext};{EAN.format(0)};12,90;2026-10-01T08:00:00+02:00\n"
            f"{shop.ext};{EAN.format(1)};20.90;2026-10-01T06:00:00Z\n"
            f"{shop.ext};9990000000001;5.00;2026-10-01T06:00:00Z\n"            # neznámý EAN: uloží se bez produktu
            f"NEZNAMA;{EAN.format(2)};1.00;2026-10-01T06:00:00Z\n"             # neznámá prodejna
            f"{shop.ext};{EAN.format(3)};abc;2026-10-01T06:00:00Z\n"           # neplatná cena
            f"{shop.ext};{EAN.format(4)};3.00;2026-10-01 06:00\n"              # čas bez zóny
            ).encode("utf-8")
    first = pos_price_source.import_csv(db, shop.tenant.id, body)
    assert (first["rows_total"], first["rows_inserted"], first["rows_rejected"]) == (6, 3, 3)
    assert sorted(error["line"] for error in first["errors"]) == [5, 6, 7]
    rows = {row.product_code: row for row in db.query(PosPrice).filter(PosPrice.tenant_id == shop.tenant.id)}
    assert rows[EAN.format(0)].price == Decimal("12.90") and rows[EAN.format(0)].product_id == shop.products[0].id
    assert rows[EAN.format(0)].valid_from == datetime(2026, 10, 1, 6, 0, tzinfo=timezone.utc)
    assert rows["9990000000001"].product_id is None
    again = pos_price_source.import_csv(db, shop.tenant.id, body)                # stejný soubor: nic nového
    assert (again["rows_inserted"], again["rows_unchanged"]) == (0, 3)
    with pytest.raises(pos_price_source.PosSourceError):
        pos_price_source.import_csv(db, shop.tenant.id, b"a;b\n1;2\n")           # chybí povinné sloupce
    # API: jen správce; první import nastaví zdroj tenantu na CSV.
    admin, manager = _auth(_user(db, shop.tenant, RoleName.TENANT_ADMIN)), _auth(_user(db, shop.tenant, RoleName.STORE_MANAGER, [shop.store]))
    assert client.post("/api/pos/prices/import", headers=manager, content=body).status_code == 403
    uploaded = client.post("/api/pos/prices/import", headers=admin, content=body)
    assert uploaded.status_code == 200 and uploaded.json()["rows_unchanged"] == 3
    assert client.get("/api/pos/source", headers=admin).json()["kind"] == "CSV"
    assert client.put("/api/pos/source", headers=admin, json={"kind": "Demo Retail"}).status_code == 422
    assert client.put("/api/pos/source", headers=manager, json={"kind": "CSV"}).status_code == 403


# ======================================================================================== CENOVÁ PARITA

def test_simulated_pos_finds_every_injected_difference_and_nothing_else(db, shop):
    extra = "9990000000001"
    _simulated(db, shop, [
        {"store": shop.ext, "ean": EAN.format(0), "kind": "PRICE", "price": "99.00"},      # liší se
        {"store": shop.ext, "ean": EAN.format(1), "kind": "PRICE", "price": "20.91"},      # o haléř = zaokrouhlení
        {"store": shop.ext, "ean": EAN.format(2), "kind": "ROUNDING"},                     # 30,90 -> 31,00
        {"store": shop.ext, "ean": EAN.format(3), "kind": "MISSING"},                      # jen u nás
        {"store": shop.ext, "ean": extra, "kind": "EXTRA", "price": "5.00"},               # jen v pokladně
    ])
    expected = {
        ("PRICE_PARITY", "DIFFERS", EAN.format(0)), ("PRICE_PARITY", "ROUNDING", EAN.format(1)),
        ("PRICE_PARITY", "ROUNDING", EAN.format(2)), ("PRICE_PARITY", "ONLY_OURS", EAN.format(3)),
        ("PRICE_PARITY", "ONLY_POS", extra),
    }
    first = _run(db, shop)
    assert _open(db, shop) == expected                                    # všech pět a nic navíc
    assert (first["differences_open"], first["differences_new"], first["stores_compared"], first["pairs_compared"]) == (5, 5, 1, 7)
    differs = db.query(PosPriceDifference).filter(PosPriceDifference.tenant_id == shop.tenant.id,
                                                  PosPriceDifference.category == "DIFFERS").one()
    assert (differs.our_price, differs.pos_price, differs.difference) == (Decimal("10.90"), Decimal("99.00"), Decimal("-88.10"))
    again = _run(db, shop)                                                # opakovaný běh nic nezdvojí
    assert (again["differences_open"], again["differences_new"], again["differences_resolved"]) == (5, 0, 0)
    # 8A-SCALE-2F po běhu 8: zápis po dávkách — první běh zapsal 5 rozdílů jednou dávkou, opakovaný nezapisuje nic.
    assert again["statements"] == first["statements"] - 1
    store_summary_service.recompute(db)
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == shop.store.id).populate_existing().one()
    assert (summary.price_mismatch_count, summary.shelf_pos_mismatch_count) == (1, 0)      # počítá se jen DIFFERS
    # Nic se neopravuje: naše ceny i cenovky zůstaly.
    assert [device.desired_price for device in shop.devices[:2]] == [10.9, 20.9]
    # Pokladna cenu srovná -> rozdíl se uzavře; „jen v pokladně“ jde ze zdroje vypnout.
    _simulated(db, shop, [{"store": shop.ext, "ean": EAN.format(3), "kind": "MISSING"}], only_pos="OFF")
    fixed = _run(db, shop)
    assert _open(db, shop) == {("PRICE_PARITY", "ONLY_OURS", EAN.format(3))} and fixed["differences_resolved"] == 4
    # PAUSED: prodejna se neporovnává vůbec.
    store_mode_service.change_mode(db, tenant_id=shop.tenant.id, store_id=shop.store.id, mode="PAUSED", user_id=None,
                                   role_name="TENANT_ADMIN")
    paused = _run(db, shop)
    assert _open(db, shop) == set() and paused["pairs_compared"] == 0
    assert db.query(PosComparisonRun).filter(PosComparisonRun.tenant_id == shop.tenant.id).count() == 4


def test_simulated_source_is_refused_outside_development(monkeypatch):
    monkeypatch.setattr(pos_price_source, "simulated_allowed", lambda: False)
    with pytest.raises(pos_price_source.PosSourceError):
        pos_price_source.build_source("SIMULATED", {})
    assert pos_price_source.build_source("CSV").kind == "CSV"
    with pytest.raises(pos_price_source.PosSourceError):
        pos_price_source.build_source("Demo Retail")


# ====================================================================================== REGÁL × POKLADNA

def _backdate_shown(db, device, shown_at: datetime) -> None:
    """Testovací příprava: cenovka ukazuje potvrzený obsah už od `shown_at` (řádek historie nejde upravit -> nahradí se)."""
    row = db.query(ShelfPriceHistory).filter(ShelfPriceHistory.device_id == device.id).order_by(ShelfPriceHistory.recorded_at.desc()).first()
    values = {column.name: getattr(row, column.name) for column in ShelfPriceHistory.__table__.columns if column.name != "id"}
    db.execute(text("DELETE FROM shelf_price_history WHERE device_id = :d"), {"d": device.id})
    db.execute(ShelfPriceHistory.__table__.insert().values({**values, "confirmed_at": shown_at}))
    db.commit()


def _incidents(db, world) -> int:
    return db.query(SystemEvent).filter(SystemEvent.tenant_id == world.tenant.id, SystemEvent.event_type == "PRICE_MISMATCH",
                                        SystemEvent.entity_type == "Store", SystemEvent.is_resolved.is_(False)).count()


def test_shelf_pos_window_incident_and_auto_resolve(db, world):  # noqa: F811
    world.product.ean = EAN.format(50)
    db.commit()
    _user(db, world.tenant, RoleName.TENANT_ADMIN)                           # příjemce notifikací
    assert _update(db, world).status == JobStatus.SUCCESS and world.device.display_sync_state == "IN_SYNC"   # regál: 20,00
    now = _now()
    _backdate_shown(db, world.device, now - timedelta(hours=2))
    _pos(db, world, EAN.format(50), "20.00", now - timedelta(hours=3))
    assert _run(db, world, now=now)["differences_open"] == 0                    # shoda
    started = now - timedelta(minutes=5)
    _pos(db, world, EAN.format(50), "25.00", started)                          # v pokladně začala platit nová cena
    recent = _run(db, world, now=now)
    shelf = db.query(PosPriceDifference).filter(PosPriceDifference.tenant_id == world.tenant.id,
                                                PosPriceDifference.kind == "SHELF_POS").populate_existing().one()
    assert (shelf.shelf_price, shelf.pos_price, shelf.device_id) == (Decimal("20.00"), Decimal("25.00"), world.device.id)
    assert shelf.mismatch_since == started and shelf.resolved_at is None       # okno začíná platností ceny v pokladně
    assert (recent["incidents_opened"], _incidents(db, world)) == (0, 0)       # 5 min < práh 15 min: žádný incident
    # Přechod přes práh -> právě jeden incident na prodejnu; opakovaný běh nic nezdvojí.
    later = now + timedelta(minutes=12)
    assert _run(db, world, now=later)["incidents_opened"] == 1 and _run(db, world, now=later)["incidents_opened"] == 0
    event = db.query(SystemEvent).filter(SystemEvent.tenant_id == world.tenant.id, SystemEvent.event_type == "PRICE_MISMATCH",
                                         SystemEvent.entity_type == "Store").one()
    assert (event.entity_id, event.store_id, event.is_resolved, event.severity) == (str(world.store.id), world.store.id, False, "CRITICAL")
    store_summary_service.recompute(db)
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == world.store.id).populate_existing().one()
    assert (summary.shelf_pos_mismatch_count, summary.oldest_shelf_pos_mismatch_at) == (1, started)
    assert store_summary_service.price_exception_of("ONLINE", 1, started, later) == "SHELF_POS_MISMATCH"
    assert store_summary_service.price_exception_of("OFFLINE", 1, later, later) == "SHELF_PRICES_MAY_BE_STALE"   # offline: hned
    assert store_summary_service.price_exception_of("ONLINE", 1, later, later) is None
    db.refresh(world.device)
    assert world.device.actual_price == 20.0                                   # nic se neopravilo samo
    # Cena se změní i u nás -> cenovka potvrdí 25,00 -> okno se uzavře okamžikem potvrzení, incident se sám vyřeší.
    world.product.base_price = Decimal("25.00")
    db.commit()
    _update(db, world)
    confirmed = db.query(ShelfPriceHistory).filter(ShelfPriceHistory.device_id == world.device.id).order_by(
        ShelfPriceHistory.recorded_at.desc()).first()
    closed = _run(db, world, now=_now() + timedelta(seconds=1))
    db.refresh(shelf)
    assert shelf.resolved_at == confirmed.confirmed_at and closed["incidents_resolved"] == 1
    # SQL ukládá CAST(epoch AS integer) = zaokrouhlení; ořezání v Pythonu dávalo nestabilně o 1 s méně (8A-SCALE-1G).
    assert shelf.window_seconds == round((confirmed.confirmed_at - started).total_seconds())
    db.refresh(event)
    assert event.is_resolved is True and _incidents(db, world) == 0
    kinds = {row.kind for row in db.query(NotificationDelivery).filter(NotificationDelivery.system_event_id == event.id)}
    assert kinds == {"INCIDENT", "RESOLVED"}                                   # notifikace při otevření a vyřešení


def test_shadow_store_reports_parity_but_no_shelf_comparison_and_no_incident(db, world):  # noqa: F811
    world.product.ean = EAN.format(51)
    db.commit()
    _update(db, world)
    now = _now()
    _backdate_shown(db, world.device, now - timedelta(hours=2))
    _pos(db, world, EAN.format(51), "25.00", now - timedelta(hours=1))
    store_mode_service.change_mode(db, tenant_id=world.tenant.id, store_id=world.store.id, mode="SHADOW", user_id=None,
                                   role_name="TENANT_ADMIN")
    result = _run(db, world, now=now)
    assert _open(db, world) == {("PRICE_PARITY", "DIFFERS", EAN.format(51))}   # jen report, žádný SHELF_POS
    assert result["incidents_opened"] == 0 and _incidents(db, world) == 0


# ======================================================================================= KONSTANTNÍ SQL

def _network(db, stores: int, products: int = 300, devices_per_store: int = 5) -> Tenant:
    """Síť `stores` prodejen × `products` produktů: cena pokladny pro KAŽDOU dvojici, pár cenovek na prodejnu."""
    tenant = Tenant(name=f"P11 síť {stores}", slug=f"p11-{stores}-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    store_ids = [uuid.uuid4() for _ in range(stores)]
    product_ids = [uuid.uuid4() for _ in range(products)]
    db.execute(Store.__table__.insert(), [{"id": store_id, "tenant_id": tenant.id, "name": f"P11 {index}", "external_id": f"N{index}"}
                                          for index, store_id in enumerate(store_ids)])
    db.execute(Product.__table__.insert(), [{"id": product_id, "tenant_id": tenant.id, "name": f"P {index}", "ean": f"85911{index:08d}",
                                             "base_price": Decimal("19.90")} for index, product_id in enumerate(product_ids)])
    db.execute(ESLDevice.__table__.insert(), [{
        "id": uuid.uuid4(), "tenant_id": tenant.id, "hardware_id": f"P11-{uuid.uuid4().hex[:12]}", "store_id": store_id,
        "assigned_product_id": product_ids[(index * 7 + slot) % products], "desired_price": 19.9 + (slot == 0),
        "applied_promo": False,
    } for index, store_id in enumerate(store_ids) for slot in range(devices_per_store)])
    db.execute(text(
        "INSERT INTO pos_prices (tenant_id, store_id, product_id, product_code, price, valid_from, source) "
        "SELECT :t, s.id, p.id, p.ean, 19.90, now() - interval '1 hour', 'CSV' FROM stores s, products p "
        "WHERE s.tenant_id = :t AND p.tenant_id = :t"), {"t": tenant.id})
    db.commit()
    return tenant


def _drop_network(db, tenant) -> None:
    for table in ("pos_price_differences", "pos_comparison_runs", "pos_prices", "esl_devices", "store_operational_summary",
                  "rendered_artifacts", "stores", "products"):
        db.execute(text(f"DELETE FROM {table} WHERE tenant_id = :t"), {"t": tenant.id})
    db.commit()


def test_comparison_statement_count_does_not_grow_with_stores_or_products(db, monkeypatch):
    # 8A-SCALE-1G (ADR 8A-SCALE-1G/7): pevný počet příkazů NA ČÁST prodejen; s částí přes celou síť se nemění s počtem
    # prodejen ani produktů, s menší částí přibudou přesně 2 příkazy na každou další část (jiná transakce, stejný příkaz).
    # 8A-SCALE-2F bod 5 (ADR 8A-SCALE-2F/10): část = jeden příkaz, který porovná i uzavře nenalezené rozdíly.
    # 8A-SCALE-2F po běhu 8: zápis rozdílů běží po dávkách POS_COMPARE_WRITE_BATCH — dávky se odečtou (rostou jen
    # s počtem ZAPSANÝCH rozdílů, ne s prodejnami ani produkty) a pevná část se porovná jako dřív.
    costs = {}
    batch = comparison.settings.POS_COMPARE_WRITE_BATCH
    for stores, chunk in ((3, 1000), (150, 1000), (150, 50)):
        monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", chunk)
        tenant = _network(db, stores)
        try:
            result = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
            assert (result["stores_compared"], result["pairs_compared"]) == (stores, stores * 300)
            assert result["counts"]["PRICE_PARITY"]["DIFFERS"] == stores          # jedna záměrně jiná cena na prodejnu
            assert result["store_chunks"] == -(-stores // chunk)
            per_chunk = result["differences_new"] // stores * min(chunk, stores)
            costs[(stores, chunk)] = result["statements"] - result["store_chunks"] * -(-per_chunk // batch)
        finally:
            _drop_network(db, tenant)
    print(f"\n[8A-2B-11 SQL] porovnání: {costs[(3, 1000)]} příkazů při 3 prodejnách, {costs[(150, 1000)]} při 150 "
          f"prodejnách × 300 produktů, {costs[(150, 50)]} při 150 prodejnách po 50")
    # 8A-SCALE-1G +1 (seznam prodejen), 8A-SCALE-2F +1 (prodejny s otevřenými rozdíly); 8A-SCALE-2F bod 5: tři
    # porovnání části v jednom příkazu
    assert costs[(3, 1000)] == costs[(150, 1000)] <= 9
    assert costs[(150, 50)] == costs[(150, 1000)] + 2 * 2       # na další část: SET LOCAL jit + 1 příkaz


def test_one_statement_per_store_finds_every_kind_of_difference(db, monkeypatch):
    """8A-SCALE-2F bod 5 (ADR 8A-SCALE-2F/10): prodejna = JEDEN porovnávací příkaz pro paritu, regál × pokladna
    i volitelná pole. Výsledek se rovná nezávisle spočtenému očekávání a opakovaný běh nic nezaloží ani neuzavře."""
    monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", 1)
    tenant = _network(db, 4, products=40, devices_per_store=12)
    # Potvrzený obsah každé cenovky: CANONICAL artefakt na produkt; třetina produktů ukazuje jinou cenu než pokladna
    # (19.90) a pokladna má u všech jednotkovou cenu, kterou cenovky neukazují -> rozdíly SHELF_POS i UNIT_PRICE.
    db.execute(text("""
        INSERT INTO rendered_artifacts (tenant_id, kind, render_key, content_hash, content_fingerprint, format, width, height,
                                        palette, size_bytes, storage_uri, render_input)
        SELECT :t, 'CANONICAL', 'p11-' || p.id, 'h-' || p.id, 'fp-' || p.id, 'PNG', 10, 10, 'RGB', 0, 'mem:test',
               jsonb_build_object('price', CASE WHEN abs(hashtext(p.id::text)) % 3 = 0 THEN '18.00' ELSE '19.90' END)
        FROM products p WHERE p.tenant_id = :t"""), {"t": tenant.id})
    db.execute(text("UPDATE esl_devices SET confirmed_fingerprint = 'fp-' || assigned_product_id, confirmed_at = now() "
                    "WHERE tenant_id = :t"), {"t": tenant.id})
    db.execute(text("UPDATE pos_prices SET unit_price = 99.50 WHERE tenant_id = :t"), {"t": tenant.id})
    db.commit()
    # Očekávání nezávisle na porovnávacím příkazu: cenovky, jejichž potvrzený obsah ukazuje jinou cenu než pokladna.
    shelf_differs = db.execute(text("""
        SELECT count(*) FROM esl_devices d JOIN rendered_artifacts a ON a.tenant_id = d.tenant_id
            AND a.content_fingerprint = d.confirmed_fingerprint
        WHERE d.tenant_id = :t AND a.render_input->>'price' <> '19.90'"""), {"t": tenant.id}).scalar()
    versions = text("SELECT id, xmin::text FROM pos_price_differences WHERE tenant_id = :t AND resolved_at IS NULL")
    try:
        first = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
        before = dict(db.execute(versions, {"t": tenant.id}).all())
        db.commit()
        again = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
        after = dict(db.execute(versions, {"t": tenant.id}).all())
        db.commit()
        monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", 1000)
        whole = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
    finally:
        _drop_network(db, tenant)
    assert before and after == before               # trvající rozdíl beze změny se nepřepisuje (stejná verze řádku)
    assert 0 < shelf_differs < 4 * 12
    assert (first["stores_compared"], first["pairs_compared"], first["shelf_devices"]) == (4, 4 * 40, 4 * 12)
    # Na prodejnu: 1 cenovka s desired 20.90 (DIFFERS), 28 produktů jen v pokladně (12 z 40 má cenovku).
    assert first["counts"]["PRICE_PARITY"] == {"DIFFERS": 4, "ONLY_POS": 4 * 28}
    assert first["counts"]["SHELF_POS"] == {"DIFFERS": shelf_differs}
    assert first["counts"]["UNIT_PRICE"] == {"ONLY_POS": 4 * 12}               # pokladna má údaj, cenovka ne
    assert "REFERENCE_PRICE" not in first["counts"]
    assert first["differences_new"] == first["differences_open"] == 4 + 4 * 28 + shelf_differs
    assert again["counts"] == whole["counts"] == first["counts"]
    assert (again["differences_new"], again["differences_resolved"]) == (0, 0)
    # Každá další část = SET LOCAL jit + 1 příkaz (porovnání i uzavření); ostatní příkazy nezávisí na prodejnách.
    # 8A-SCALE-2F po běhu 8: první běh navíc 1 dávka zápisu na prodejnu (< POS_COMPARE_WRITE_BATCH rozdílů).
    assert first["statements"] == again["statements"] + 4
    assert again["statements"] == whole["statements"] + 3 * 2


def test_comparison_runs_in_short_transactions_and_excludes_a_concurrent_run(db, monkeypatch):
    """8A-SCALE-1G: části prodejen jsou samostatné transakce (commit po každé) a výsledek se rovná běhu v jedné části;
    souběžný běh téhož tenantu se přeskočí i v okamžiku MEZI transakcemi částí (zámek relace na vyhrazeném spojení)."""
    from sqlalchemy import event as sa_event

    from app.db.session import SessionLocal

    monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", 2)
    tenant = _network(db, 5)
    tenant_id = tenant.id          # uvnitř after_commit nesmí session vydat SQL (expirovaný objekt by ho vydal)
    commits, concurrent = [], []

    def _on_commit(_session):
        commits.append(1)
        if len(commits) == 2:                                   # po první části: jiný běh téhož tenantu
            other = SessionLocal()
            try:
                concurrent.append(comparison.run_for_tenant(other, tenant_id, origin="MANUAL", sync_source=False))
            finally:
                other.close()

    sa_event.listen(db, "after_commit", _on_commit)
    try:
        chunked = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
    finally:
        sa_event.remove(db, "after_commit", _on_commit)
    try:
        monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", 1000)
        whole = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
    finally:
        _drop_network(db, tenant)
    assert chunked["store_chunks"] == 3 and len(commits) >= 1 + 3 + 1            # založení běhu, 3 části, závěr
    assert concurrent == [{"skipped": "overlap"}]
    for key in ("stores_compared", "pairs_compared", "differences_open", "counts", "shelf_devices"):
        assert chunked[key] == whole[key], key
    assert whole["differences_new"] == 0 and whole["differences_resolved"] == 0  # druhý běh: nic nového ani zmizelého



class _Transactions:
    """Délka a počet zapsaných řádků každé NEJVNĚJŠÍ transakce session (savepointy se nepočítají)."""

    def __init__(self, db):
        from sqlalchemy import event as sa_event
        self.db, self.event, self.durations, self.rows, self._start, self._rows = db, sa_event, [], [], None, 0

    def _create(self, _session, transaction):
        if transaction.parent is None:
            self._start, self._rows = time.perf_counter(), 0

    def _end(self, _session, transaction):
        if transaction.parent is None and self._start is not None:
            self.durations.append(time.perf_counter() - self._start)
            self.rows.append(self._rows)
            self._start = None

    def _executed(self, _conn, cursor, statement, _params, _context, _many):
        if statement.lstrip().startswith(("INSERT INTO pos_price_differences", "UPDATE pos_price_differences")):
            self._rows += max(cursor.rowcount, 0)

    def __enter__(self):
        self.event.listen(self.db, "after_transaction_create", self._create)
        self.event.listen(self.db, "after_transaction_end", self._end)
        self.event.listen(self.db.get_bind(), "after_cursor_execute", self._executed)
        return self

    def __exit__(self, *_exc):
        self.event.remove(self.db, "after_transaction_create", self._create)
        self.event.remove(self.db, "after_transaction_end", self._end)
        self.event.remove(self.db.get_bind(), "after_cursor_execute", self._executed)


def test_differences_are_written_and_closed_in_fixed_batches(db, monkeypatch):
    """8A-SCALE-2F po běhu 8: příprava prodejny jedním čtecím příkazem, zápis i uzavření rozdílů po dávkách
    POS_COMPARE_WRITE_BATCH, každá vlastní transakce. Žádná transakce nezapíše víc řádků než dávka, ať má prodejna
    rozdílů kolik chce; výsledek se rovná běhu s dávkou přes celou prodejnu."""
    monkeypatch.setattr(comparison.settings, "POS_COMPARE_STORE_CHUNK", 1)
    tenant = _network(db, 3, products=60)                 # na prodejnu 1 DIFFERS + 55 „jen v pokladně“
    opened = text("SELECT store_id, kind, category, product_code, our_price, pos_price, difference FROM pos_price_differences "
                  "WHERE tenant_id = :t AND resolved_at IS NULL")
    try:
        monkeypatch.setattr(comparison.settings, "POS_COMPARE_WRITE_BATCH", 7)
        with _Transactions(db) as tx:
            small = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
        small_rows = set(db.execute(opened, {"t": tenant.id}).all())
        db.commit()
        assert small["differences_new"] == small["differences_open"] == 3 * 56
        assert max(tx.rows) == 7 and sum(tx.rows) == 3 * 56            # 8 dávek po 7 řádcích na prodejnu
        # Pokladna srovná ceny všech produktů s cenovkou a „jen v pokladně“ zmizí -> uzavření po dávkách.
        db.execute(text("DELETE FROM pos_prices pp WHERE pp.tenant_id = :t AND NOT EXISTS (SELECT 1 FROM esl_devices d "
                        "WHERE d.store_id = pp.store_id AND d.assigned_product_id = pp.product_id)"), {"t": tenant.id})
        db.execute(text("UPDATE pos_prices SET price = 20.90 WHERE tenant_id = :t AND product_id IN "
                        "(SELECT assigned_product_id FROM esl_devices WHERE tenant_id = :t AND desired_price > 20)"),
                   {"t": tenant.id})
        db.commit()
        with _Transactions(db) as tx:
            closed = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
        assert closed["differences_resolved"] == 3 * 56 and closed["differences_open"] == 0
        assert max(tx.rows) == 7
        # Stejný vstup s dávkou přes celou prodejnu: stejné otevřené rozdíly.
        db.execute(text("DELETE FROM pos_price_differences WHERE tenant_id = :t"), {"t": tenant.id})
        db.execute(text("DELETE FROM pos_prices WHERE tenant_id = :t"), {"t": tenant.id})
        db.execute(text(
            "INSERT INTO pos_prices (tenant_id, store_id, product_id, product_code, price, valid_from, source) "
            "SELECT :t, s.id, p.id, p.ean, 19.90, now() - interval '1 hour', 'CSV' FROM stores s, products p "
            "WHERE s.tenant_id = :t AND p.tenant_id = :t"), {"t": tenant.id})
        db.commit()
        monkeypatch.setattr(comparison.settings, "POS_COMPARE_WRITE_BATCH", 500)
        whole = comparison.run_for_tenant(db, tenant.id, origin="MANUAL", sync_source=False)
        whole_rows = set(db.execute(opened, {"t": tenant.id}).all())
        db.commit()
    finally:
        _drop_network(db, tenant)
    assert whole["counts"] == small["counts"] and whole_rows == small_rows


def test_store_incidents_for_150_stores_at_once_open_and_close_in_short_parts(db, monkeypatch):
    """8A-SCALE-2F po běhu 8: 150 prodejen překročí práh regál ↔ pokladna současně (vývojový běh 8: jedna transakce
    3,5 s). Incidenty se otevřou i uzavřou po POS_INCIDENT_CHUNK prodejnách, commit po každé části, žádná transakce
    přes 1 s; opakované volání nic nezdvojí."""
    tenant = _network(db, 150, products=3, devices_per_store=1)
    since = datetime.now(timezone.utc) - timedelta(hours=2)
    db.execute(text(
        "INSERT INTO pos_price_differences (tenant_id, store_id, kind, category, product_code, device_id, pos_price, "
        "shelf_price, difference, mismatch_since, first_run_id, last_run_id, detected_at, last_seen_at) "
        "SELECT :t, d.store_id, 'SHELF_POS', 'DIFFERS', 'X', d.id, 19.90, 18.00, -1.90, :since, :run, :run, :since, :since "
        "FROM esl_devices d WHERE d.tenant_id = :t"), {"t": tenant.id, "since": since, "run": uuid.uuid4()})
    db.commit()
    open_incidents = text("SELECT count(*) FROM system_events WHERE tenant_id = :t AND event_type = 'PRICE_MISMATCH' "
                          "AND entity_type = 'Store' AND NOT is_resolved")
    # Skutečné transakce zápisu incidentů: řádky jedné transakce mají stejné xmin.
    per_transaction = text("SELECT count(*) FROM system_events WHERE tenant_id = :t AND event_type = 'PRICE_MISMATCH' "
                           "AND entity_type = 'Store' GROUP BY xmin::text")
    try:
        with _Transactions(db) as tx:
            assert comparison.sync_incidents(db, tenant.id) == (150, 0)
        assert db.execute(open_incidents, {"t": tenant.id}).scalar() == 150
        chunk = comparison.settings.POS_INCIDENT_CHUNK
        assert sorted(db.execute(per_transaction, {"t": tenant.id}).scalars()) == [chunk] * (150 // chunk)
        db.commit()
        assert max(tx.durations) < 1.0, tx.durations
        assert comparison.sync_incidents(db, tenant.id) == (0, 0)                  # idempotentní
        db.execute(text("UPDATE pos_price_differences SET resolved_at = now() WHERE tenant_id = :t"), {"t": tenant.id})
        db.commit()
        with _Transactions(db) as tx:
            assert comparison.sync_incidents(db, tenant.id) == (0, 150)
        assert db.execute(open_incidents, {"t": tenant.id}).scalar() == 0
        assert sorted(db.execute(per_transaction, {"t": tenant.id}).scalars()) == [chunk] * (150 // chunk)  # uzavření
        db.commit()
        assert len(tx.durations) > 150 // chunk and max(tx.durations) < 1.0, tx.durations
    finally:
        db.rollback()
        db.execute(text("DELETE FROM notification_deliveries WHERE system_event_id IN "
                        "(SELECT id FROM system_events WHERE tenant_id = :t)"), {"t": tenant.id})
        db.execute(text("DELETE FROM system_events WHERE tenant_id = :t"), {"t": tenant.id})
        db.commit()
        _drop_network(db, tenant)


# ================================================================================== SHELF_PRICE_HISTORY

def _history(db, device) -> list[ShelfPriceHistory]:
    return (db.query(ShelfPriceHistory).filter(ShelfPriceHistory.device_id == device.id)
            .order_by(ShelfPriceHistory.confirmed_at, ShelfPriceHistory.recorded_at).populate_existing().all())


def test_history_is_written_on_every_confirmation_and_survives_artifact_gc(db, world):  # noqa: F811
    _update(db, world)                                                         # 20,00 potvrzeno readbackem
    first, = _history(db, world.device)
    artifact_hash = db.execute(text(
        "SELECT content_hash FROM rendered_artifacts WHERE tenant_id = :t AND kind = 'CANONICAL' AND content_fingerprint = :f"),
        {"t": world.tenant.id, "f": world.device.confirmed_fingerprint}).scalar()
    assert (first.displayed_price, first.currency, first.confirmation_level) == (Decimal("20.00"), "CZK", "DISPLAY_CONFIRMED")
    assert (first.content_hash, first.content_fingerprint) == (artifact_hash, world.device.confirmed_fingerprint)
    assert (first.tenant_id, first.store_id, first.product_id) == (world.tenant.id, world.store.id, world.product.id)
    assert (first.price_source, first.origin, first.confirmed_at) == ("RENDER_INPUT", "CONFIRMATION", world.device.confirmed_at)
    poll_one_device(db, world.tenant.id, world.device.id, {})                  # opakovaný readback téhož obsahu
    poll_one_device(db, world.tenant.id, world.device.id, {})
    assert len(_history(db, world.device)) == 1
    world.product.base_price = Decimal("22.50")
    db.commit()
    _update(db, world)
    rows = _history(db, world.device)
    assert [row.displayed_price for row in rows] == [Decimal("20.00"), Decimal("22.50")]
    # GC smí obraz smazat — záznam zůstává celý.
    db.execute(text("UPDATE hardware_operations SET wire_artifact_id = NULL, canonical_artifact_id = NULL WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.execute(text("DELETE FROM rendered_artifacts WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.commit()
    assert [(row.displayed_price, row.content_hash is not None) for row in _history(db, world.device)] == [
        (Decimal("20.00"), True), (Decimal("22.50"), True)]
    # Append-only: existující záznam nejde změnit.
    with pytest.raises(DBAPIError):
        db.execute(text("UPDATE shelf_price_history SET displayed_price = 1 WHERE device_id = :d"), {"d": world.device.id})
    db.rollback()
    assert _history(db, world.device)[0].displayed_price == Decimal("20.00")


def test_price_evidence_export_is_admin_only_audited_and_scoped(db, world):  # noqa: F811
    world.product.ean, world.store.external_id = EAN.format(60), "S11-EV"
    db.commit()
    _update(db, world)
    world.product.base_price = Decimal("21.00")
    db.commit()
    _update(db, world)
    admin = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    manager = _auth(_user(db, world.tenant, RoleName.STORE_MANAGER, [world.store]))
    other = Tenant(name="P11 cizí", slug=f"p11-x-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    stranger = _auth(_user(db, other, RoleName.TENANT_ADMIN))
    path = f"/api/stores/{world.store.id}/price-evidence"
    period = {"from": (_now() - timedelta(days=1)).isoformat(), "to": (_now() + timedelta(minutes=1)).isoformat()}
    assert client.get(path, headers=manager, params=period).status_code == 403          # jen správce
    assert client.get(path, headers=stranger, params=period).status_code == 404         # cizí tenant
    assert client.get(path, headers=admin, params={"from": "2026-01-01T00:00:00", "to": "2026-01-02T00:00:00"}).status_code == 422
    assert client.get(path, headers=admin, params={"from": period["to"], "to": period["from"]}).status_code == 422
    listed = client.get(path, headers=admin, params=period).json()
    assert [item["displayed_price"] for item in listed["items"]] == [20.0, 21.0]
    assert listed["items"][0]["shown_until"] == listed["items"][1]["confirmed_at"]        # interval končí další změnou
    assert listed["items"][1]["shown_until"] is None and listed["items"][1]["last_readback_at"] is not None
    only = client.get(path, headers=admin, params={**period, "product_id": str(uuid.uuid4())})
    assert only.status_code == 404
    exported = client.get(f"{path}/export", headers=admin, params={**period, "product_id": str(world.product.id)})
    assert exported.status_code == 200 and exported.headers["content-type"].startswith("text/csv")
    assert "attachment" in exported.headers["content-disposition"] and exported.headers["x-export-rows"] == "2"
    lines = exported.content.decode("utf-8-sig").strip().split("\r\n")
    assert lines[0].split(";") == list(price_evidence_service.CSV_HEADER) and len(lines) == 3
    cells = lines[1].split(";")
    assert cells[:5] == ["S11-EV", world.device.hardware_id, EAN.format(60), world.product.name, "20.00"]
    assert cells[9] == "DISPLAY_CONFIRMED" and len(cells[10]) == 64                       # úroveň potvrzení, content_hash
    assert client.get(f"{path}/export", headers=manager, params=period).status_code == 403
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == world.tenant.id, AuditLog.action == AuditAction.API_REQUEST,
                                      AuditLog.entity_id == str(world.store.id)).all()
    assert [row.details["export"] for row in audit] == ["SHELF_PRICE_HISTORY"] and audit[0].details["rows"] == 2


def test_evidence_retention_keeps_the_latest_record_of_every_device(db, world):  # noqa: F811
    _update(db, world)
    old = _now() - timedelta(days=settings.SHELF_PRICE_HISTORY_RETENTION_DAYS + 10)
    current, = _history(db, world.device)
    base = {column.name: getattr(current, column.name) for column in ShelfPriceHistory.__table__.columns if column.name != "id"}
    lonely = uuid.uuid4()                                                      # zařízení, které se 3 roky nezměnilo
    db.execute(ShelfPriceHistory.__table__.insert(), [
        {**base, "confirmed_at": old, "recorded_at": old, "displayed_price": Decimal("9.90")},          # nahrazený starý
        {**base, "device_id": lonely, "confirmed_at": old, "recorded_at": old},                          # poslední stav
    ])
    db.commit()
    report = price_evidence_service.apply_retention(db)
    assert report["deleted"] == 1 and report["retention_days"] == 1095          # výchozí retence 3 roky
    assert [row.displayed_price for row in _history(db, world.device)] == [Decimal("20.00")]
    assert db.query(ShelfPriceHistory).filter(ShelfPriceHistory.device_id == lonely).count() == 1


def test_store_comparison_api_lists_counts_and_exports(db, shop):
    _simulated(db, shop, [{"store": shop.ext, "ean": EAN.format(0), "kind": "PRICE", "price": "99.00"}])
    admin = _auth(_user(db, shop.tenant, RoleName.TENANT_ADMIN))
    manager = _auth(_user(db, shop.tenant, RoleName.STORE_MANAGER, [shop.store]))
    outsider = _auth(_user(db, shop.tenant, RoleName.STORE_OPERATOR))
    assert client.post("/api/pos/comparison/run", headers=manager).status_code == 403
    ran = client.post("/api/pos/comparison/run", headers=admin)
    assert ran.status_code == 200 and ran.json()["differences_open"] == 1
    path = f"/api/stores/{shop.store.id}/pos-comparison"
    page = client.get(path, headers=manager).json()                             # čtení ve store scope
    assert page["total"] == 1 and page["counts"] == {"PRICE_PARITY": {"DIFFERS": 1}} and page["can_run"] is False
    item = page["items"][0]
    assert (item["product_code"], item["our_price"], item["pos_price"], item["difference"]) == (EAN.format(0), 10.9, 99.0, -88.1)
    assert item["product_name"] == shop.products[0].name and item["mismatch_since"] and page["last_run"]["pairs_compared"] == 6
    assert client.get(path, headers=manager, params={"category": "ROUNDING"}).json()["total"] == 0
    assert client.get(path, headers=outsider).status_code == 404 and client.get(path, headers=admin, params={"kind": "X"}).status_code == 422  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    exported = client.get(f"{path}/export", headers=manager)
    lines = exported.content.decode("utf-8-sig").strip().split("\r\n")
    assert exported.status_code == 200 and len(lines) == 2 and lines[1].split(";")[3] == EAN.format(0)
    assert lines[1].split(";")[6:8] == ["10.90", "99.00"]
    assert len(client.get("/api/pos/comparison/runs", headers=admin).json()["items"]) == 1
    # 8A-SCALE-2F bod 5: druhý běh trvající rozdíl nepřepíše, „naposledy viděn“ je přesto začátek druhého běhu.
    assert client.post("/api/pos/comparison/run", headers=admin).json()["differences_new"] == 0
    page = client.get(path, headers=manager).json()
    assert page["items"][0]["id"] == item["id"] and page["items"][0]["detected_at"] == item["detected_at"]
    assert page["items"][0]["last_seen_at"] == page["last_run"]["started_at"] > item["last_seen_at"]


def test_pos_product_without_a_label_is_information_not_a_mismatch(db, shop):
    """8A-2B-11P: produkt pokladny, který v prodejně nemá cenovku (ONLY_POS), se nepočítá do `price_mismatch_count`
    ani do výjimek a ve výchozím výpisu a exportu není — zůstává pod informačním filtrem „bez cenovky“."""
    extra = "8599999000011"
    _simulated(db, shop, [{"store": shop.ext, "ean": extra, "kind": "EXTRA", "price": "49.90"}])
    admin = _auth(_user(db, shop.tenant, RoleName.TENANT_ADMIN))
    assert client.post("/api/pos/comparison/run", headers=admin).status_code == 200
    assert _open(db, shop) == {("PRICE_PARITY", "ONLY_POS", extra)}                # rozdíl se dál eviduje
    store_summary_service.recompute(db)
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == shop.store.id).populate_existing().one()
    assert (summary.price_mismatch_count, summary.shelf_pos_mismatch_count) == (0, 0)
    assert store_summary_service.is_exception_row(summary) is False
    listed = client.get("/api/stores/summary", headers=admin, params={"has_price_mismatch": True}).json()
    assert str(shop.store.id) not in {item["store_id"] for item in listed["items"]}
    path = f"/api/stores/{shop.store.id}/pos-comparison"
    page = client.get(path, headers=admin).json()
    assert page["total"] == 0 and page["items"] == [] and page["unlabelled_count"] == 1
    assert page["counts"] == {"PRICE_PARITY": {"ONLY_POS": 1}}
    informative = client.get(path, headers=admin, params={"category": "ONLY_POS"}).json()
    assert informative["total"] == 1 and informative["items"][0]["product_code"] == extra
    assert len(client.get(f"{path}/export", headers=admin).content.decode("utf-8-sig").strip().split("\r\n")) == 1   # jen hlavička
    filtered = client.get(f"{path}/export", headers=admin, params={"category": "ONLY_POS"}).content.decode("utf-8-sig")
    assert extra in filtered
