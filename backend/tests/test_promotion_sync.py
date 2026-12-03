"""
PROMO-1: promotion fáze integračního syncu (services/promotion_sync.py, volaná z
sync_service.run_sync AŽ PO product syncu).

13 vznik · 14 idempotence · 15 změna ceny = update · 16 zmizelá se deaktivuje ·
17 chyba get_promotions() nic nedeaktivuje a nerozbije product sync · 18 neznámý
external id · 19 tenant isolation · 20 nevalidní cena · 21 ends <= starts ·
22 naive datetime · 23 návrat deaktivované promoce ve feedu · + nejednoznačný
external_erp_id, ochrana produktu s nevalidním záznamem, propagace na ESL jen při
skutečné změně efektivní ceny, REST contract.
"""
import importlib.util
import pathlib
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import text

from app.adapters.esl.registry import get_adapter
from app.models.audit import AuditAction, AuditLog
from app.models.esl import ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob
from app.models.integration import Integration, IntegrationType, SyncStatusEnum
from app.models.product import Product, Promotion
from app.models.tenant import Tenant
from app.services.providers import rest_provider
from app.services.providers.base import ProductProvider, ProviderProduct, ProviderPromotion
from app.services.providers.rest_provider import RESTProductProvider
from app.services.sync_service import run_sync

NOW = datetime.now(timezone.utc)
DAY = timedelta(days=1)


def _PUBLIC_DNS(host, port):
    """SEC-PROD-2: fake DNS — veřejná adresa; spojení stejně obslouží MockTransport (žádná síť)."""
    return ["93.184.216.34"]
ACTIVE = (NOW - DAY, NOW + DAY)

# ERP-PROMO-OWNERSHIP-1: testy backfillu (dole) musí ověřovat PŘESNĚ tu SQL, kterou
# migrace a3b4c5d6e7f8 opravdu spustí — proto se `BACKFILL_SQL` načítá přímo ze
# souboru migrace (importlib, ne duplikovaná kopie textu), aby test nikdy nemohl
# tiše zezelenat proti jiné SQL, než jaká běží v produkci.
_MIGRATION_PATH = (
    pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
    / "a3b4c5d6e7f8_erp_promo_ownership_integration_id.py"
)


def _load_backfill_sql() -> str:
    spec = importlib.util.spec_from_file_location("erp_promo_ownership_migration", _MIGRATION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.BACKFILL_SQL


BACKFILL_SQL = _load_backfill_sql()


def _run_backfill(db) -> None:
    db.execute(text(BACKFILL_SQL))
    db.commit()


class _Provider(ProductProvider):
    def __init__(self, products, promotions=(), promotions_error: Exception | None = None):
        self._products = list(products)
        self._promotions = list(promotions)
        self._promotions_error = promotions_error

    def get_products(self):
        return self._products

    def get_product(self, external_id):
        return next((p for p in self._products if p.external_id == external_id), None)

    def get_prices(self):
        return self._products

    def get_stores(self):
        return []

    def get_promotions(self):
        if self._promotions_error is not None:
            raise self._promotions_error
        return self._promotions

    def sync(self):
        return {}


def _product(db, tenant, ext, base="100.00", name=None):
    p = Product(tenant_id=tenant.id, external_erp_id=ext, name=name or f"Produkt {ext}", base_price=Decimal(base), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _integration(db, tenant):
    i = Integration(tenant_id=tenant.id, name="Promo ERP", type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(i)
    db.commit()
    db.refresh(i)
    return i


def _pp(ext, price, starts=ACTIVE[0], ends=ACTIVE[1]):
    def iso(v):
        return v.isoformat() if isinstance(v, datetime) else v
    return ProviderPromotion(product_external_id=ext, promo_price=price, starts_at=iso(starts), ends_at=iso(ends))


def _feed_products(*products, price=None):
    return [
        ProviderProduct(external_id=p.external_erp_id, ean=None, sku=None, name=p.name,
                        price=float(p.base_price) if price is None else price)
        for p in products
    ]


def _rows(db, tenant):
    db.expire_all()
    return db.query(Promotion).filter(Promotion.tenant_id == tenant.id).order_by(Promotion.created_at, Promotion.id).all()


def _details(db, tenant, integration):
    row = (
        db.query(AuditLog)
        .filter(
            AuditLog.tenant_id == tenant.id, AuditLog.entity_id == str(integration.id),
            AuditLog.action.in_([AuditAction.ERP_SYNC_FINISHED, AuditAction.ERP_SYNC_FAILED]),
        )
        .order_by(AuditLog.timestamp.desc()).first()
    )
    return row.details


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"promo-sync-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


# --- 13-16 základní lifecycle ------------------------------------------------------------

def test_sync_creates_promotion_with_correct_tenant_and_audits_it(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)

    sync = run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))

    assert sync.status == SyncStatusEnum.SUCCESS
    (row,) = _rows(db, tenant)
    assert (row.tenant_id, row.product_id, row.is_active) == (tenant.id, p.id, True)
    assert Decimal(str(row.promo_price)) == Decimal("80.00")
    assert (row.starts_at, row.ends_at) == ACTIVE
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PROMOTION_CREATED).all()
    assert [(a.entity_id, a.source) for a in audit] == [(str(row.id), "ERP")]
    counters = _details(db, tenant, integ)["promotions"]
    assert counters["created"] == 1 and counters["error"] is None


def test_second_identical_sync_is_idempotent(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    provider = _Provider(_feed_products(p), [_pp("EXT-1", 80.0)])

    run_sync(db, integ, provider)
    (first,) = _rows(db, tenant)
    run_sync(db, integ, provider)

    (second,) = _rows(db, tenant)
    assert second.id == first.id
    counters = _details(db, tenant, integ)["promotions"]
    assert (counters["created"], counters["updated"], counters["unchanged"], counters["deactivated"]) == (0, 0, 1, 0)
    assert db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PROMOTION_CREATED).count() == 1


def test_changed_promo_price_updates_existing_row(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))
    (first,) = _rows(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 70.0)]))

    (row,) = _rows(db, tenant)
    assert row.id == first.id and Decimal(str(row.promo_price)) == Decimal("70.00") and row.is_active
    assert _details(db, tenant, integ)["promotions"]["updated"] == 1


def test_promotion_missing_from_successful_feed_is_deactivated(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))

    run_sync(db, integ, _Provider(_feed_products(p), []))

    (row,) = _rows(db, tenant)
    assert row.is_active is False
    assert _details(db, tenant, integ)["promotions"]["deactivated"] == 1


# --- 23 návrat ----------------------------------------------------------------------------

def test_deactivated_promotion_is_reactivated_when_it_returns_in_feed(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    feed = _Provider(_feed_products(p), [_pp("EXT-1", 80.0)])
    run_sync(db, integ, feed)
    (first,) = _rows(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(p), []))
    assert _rows(db, tenant)[0].is_active is False

    run_sync(db, integ, feed)

    (row,) = _rows(db, tenant)      # žádný duplicitní řádek
    assert row.id == first.id and row.is_active is True
    assert _details(db, tenant, integ)["promotions"]["updated"] == 1


# --- 17 chyba feedu -------------------------------------------------------------------------

def test_get_promotions_failure_deactivates_nothing_and_does_not_break_product_sync(db, tenant):
    p = _product(db, tenant, "EXT-1", base="100.00")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))

    sync = run_sync(db, integ, _Provider(_feed_products(p, price=110.0), promotions_error=RuntimeError("ERP /promotions 503")))

    (row,) = _rows(db, tenant)
    assert row.is_active is True                                   # nic se nedeaktivovalo
    db.refresh(p)
    assert float(p.base_price) == 110.0                            # product sync proběhl
    assert sync.status == SyncStatusEnum.SUCCESS and sync.updated_products == 1
    # SEC-PROD-2: jen stabilní kód + obecná zpráva, nikdy text výjimky.
    assert sync.error_details[-1]["stage"] == "promotions"
    assert sync.error_details[-1]["code"] == "PROMOTIONS_FEED_FAILED"
    assert "503" not in sync.error_details[-1]["error"] and "/promotions" not in sync.error_details[-1]["error"]
    assert _details(db, tenant, integ)["promotions"]["error"] == "PROMOTIONS_FEED_FAILED"


def test_rest_promotions_endpoint_outage_does_not_break_product_sync(db, tenant, monkeypatch):
    p = _product(db, tenant, "EXT-1", base="100.00")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))

    def handler(request):
        if request.url.path.endswith("/promotions"):
            return httpx.Response(404, json={"detail": "not found"})
        return httpx.Response(200, json=[{"external_id": "EXT-1", "ean": None, "sku": None, "name": p.name, "price": 105.0}])

    # SEC-PROD-2: fake DNS (veřejná IP) + mock transport — žádná skutečná síť.
    sync = run_sync(db, integ, RESTProductProvider(
        "https://erp.example/api", resolver=_PUBLIC_DNS, transport=httpx.MockTransport(handler),
    ))

    db.refresh(p)
    assert float(p.base_price) == 105.0 and sync.status == SyncStatusEnum.SUCCESS
    assert _rows(db, tenant)[0].is_active is True
    assert sync.error_details[-1]["stage"] == "promotions"


# --- 18-22 nevalidní vstupy ------------------------------------------------------------------

def test_unknown_product_external_id_is_skipped_and_counted(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)

    sync = run_sync(db, integ, _Provider(_feed_products(p), [_pp("NEEXISTUJE", 80.0)]))

    assert _rows(db, tenant) == []
    counters = _details(db, tenant, integ)["promotions"]
    assert counters["unknown_product"] == 1 and counters["skipped"][0]["product_external_id"] == "NEEXISTUJE"
    assert sync.status == SyncStatusEnum.SUCCESS


@pytest.mark.parametrize("price", [0, -5.0, 0.004, "abc", None, float("nan"), float("inf"), 1e15], ids=str)
def test_invalid_promo_price_is_skipped(db, tenant, price):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", price)]))

    assert _rows(db, tenant) == []
    assert _details(db, tenant, integ)["promotions"]["invalid"] == 1


@pytest.mark.parametrize("starts,ends", [
    (NOW, NOW), (NOW, NOW - DAY),
], ids=["equal", "reversed"])
def test_ends_at_not_after_starts_at_is_skipped(db, tenant, starts, ends):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0, starts, ends)]))

    assert _rows(db, tenant) == []
    assert _details(db, tenant, integ)["promotions"]["invalid"] == 1


@pytest.mark.parametrize("starts,ends", [
    ((NOW - DAY).replace(tzinfo=None).isoformat(), ACTIVE[1]),
    (ACTIVE[0], (NOW + DAY).replace(tzinfo=None).isoformat()),
    ("2030-01-01", "2030-02-01"),
    ("neni-datum", ACTIVE[1]),
    (None, ACTIVE[1]),
], ids=["naive-start", "naive-end", "date-only", "garbage", "none"])
def test_naive_or_unparseable_datetime_is_skipped_not_assumed_utc(db, tenant, starts, ends):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)

    sync = run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 80.0, starts, ends)]))

    assert _rows(db, tenant) == []
    assert _details(db, tenant, integ)["promotions"]["invalid"] == 1
    assert sync.status == SyncStatusEnum.SUCCESS


def test_one_invalid_promotion_does_not_stop_the_others(db, tenant):
    a, b = _product(db, tenant, "EXT-A"), _product(db, tenant, "EXT-B")
    integ = _integration(db, tenant)
    naive = (NOW - DAY).replace(tzinfo=None).isoformat()

    run_sync(db, integ, _Provider(_feed_products(a, b), [_pp("EXT-A", 80.0, naive, ACTIVE[1]), _pp("EXT-B", 70.0)]))

    (row,) = _rows(db, tenant)
    assert row.product_id == b.id
    counters = _details(db, tenant, integ)["promotions"]
    assert (counters["created"], counters["invalid"]) == (1, 1)


def test_product_with_invalid_feed_entry_keeps_its_existing_promotion_but_others_are_deactivated(db, tenant):
    a, b = _product(db, tenant, "EXT-A"), _product(db, tenant, "EXT-B")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(a, b), [_pp("EXT-A", 80.0), _pp("EXT-B", 70.0)]))
    naive = (NOW - DAY).replace(tzinfo=None).isoformat()

    run_sync(db, integ, _Provider(_feed_products(a, b), [_pp("EXT-A", 80.0, naive, ACTIVE[1])]))   # A nevalidní, B chybí

    by_product = {r.product_id: r.is_active for r in _rows(db, tenant)}
    assert by_product[a.id] is True       # nevalidní záznam není důkaz, že promoce skončila
    assert by_product[b.id] is False


# --- 19 tenant isolation -----------------------------------------------------------------------

def test_promotion_is_never_assigned_to_product_of_another_tenant(db, tenant):
    other = _other_tenant(db)
    mine = _product(db, tenant, "SHARED-1")
    theirs = _product(db, other, "SHARED-1")            # stejné external_erp_id v jiném tenantu
    only_theirs = _product(db, other, "ONLY-OTHER")
    integ = _integration(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(mine), [_pp("SHARED-1", 80.0), _pp("ONLY-OTHER", 50.0)]))

    (row,) = _rows(db, tenant)
    assert row.product_id == mine.id
    assert _rows(db, other) == []
    assert db.query(Promotion).filter(Promotion.product_id.in_([theirs.id, only_theirs.id])).count() == 0
    assert _details(db, tenant, integ)["promotions"]["unknown_product"] == 1


def test_sync_never_deactivates_promotions_of_another_tenant(db, tenant):
    other = _other_tenant(db)
    theirs = _product(db, other, "EXT-1")
    their_promo = Promotion(tenant_id=other.id, product_id=theirs.id, promo_price=Decimal("50.00"),
                            starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True)
    db.add(their_promo)
    db.commit()
    mine = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    run_sync(db, integ, _Provider(_feed_products(mine), [_pp("EXT-1", 80.0)]))

    run_sync(db, integ, _Provider(_feed_products(mine), []))     # můj feed je prázdný -> moje promo pryč

    assert _rows(db, tenant)[0].is_active is False
    db.refresh(their_promo)
    assert their_promo.is_active is True


# --- ERP-PROMO-OWNERSHIP-1: cross-integration ownership ----------------------------------------

def test_new_promotion_gets_integration_id_of_creating_integration(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a = _integration(db, tenant)

    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))

    (row,) = _rows(db, tenant)
    assert row.integration_id == integ_a.id


def test_other_integration_empty_feed_does_not_deactivate_promotion_of_first_integration(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))
    (row_a,) = _rows(db, tenant)

    run_sync(db, integ_b, _Provider(_feed_products(p), []))          # B nikdy tuto promoci neměla ve feedu

    db.refresh(row_a)
    assert row_a.is_active is True
    assert row_a.integration_id == integ_a.id


def test_second_integration_same_key_different_price_creates_own_row_not_overwrite(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))
    (row_a,) = _rows(db, tenant)

    run_sync(db, integ_b, _Provider(_feed_products(p), [_pp("EXT-1", 60.0)]))   # stejný product/starts/ends, jiná cena

    rows = _rows(db, tenant)
    assert len(rows) == 2                                             # dva NEZÁVISLÉ řádky, ne přepis
    by_integration = {r.integration_id: r for r in rows}
    assert by_integration[integ_a.id].id == row_a.id
    assert Decimal(str(by_integration[integ_a.id].promo_price)) == Decimal("80.00")   # A netknutá
    assert Decimal(str(by_integration[integ_b.id].promo_price)) == Decimal("60.00")
    assert by_integration[integ_a.id].is_active is True and by_integration[integ_b.id].is_active is True


def test_first_integration_can_still_update_its_own_promotion_when_second_integration_exists(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))
    run_sync(db, integ_b, _Provider(_feed_products(p), [_pp("EXT-1", 60.0)]))

    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 75.0)]))   # A aktualizuje VLASTNÍ řádek

    rows = {r.integration_id: r for r in _rows(db, tenant)}
    assert len(rows) == 2                                             # žádný duplicitní řádek
    assert Decimal(str(rows[integ_a.id].promo_price)) == Decimal("75.00")
    assert Decimal(str(rows[integ_b.id].promo_price)) == Decimal("60.00")      # B netknutá


def test_first_integration_deactivates_only_its_own_missing_promotion(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    run_sync(db, integ_a, _Provider(_feed_products(p), [_pp("EXT-1", 80.0)]))
    run_sync(db, integ_b, _Provider(_feed_products(p), [_pp("EXT-1", 60.0)]))

    run_sync(db, integ_a, _Provider(_feed_products(p), []))          # A's promoce zmizela z A feedu

    rows = {r.integration_id: r for r in _rows(db, tenant)}
    assert rows[integ_a.id].is_active is False
    assert rows[integ_b.id].is_active is True                        # B netknutá


def test_sync_never_touches_legacy_unowned_promotion(db, tenant):
    p = _product(db, tenant, "EXT-1")
    legacy = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("55.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(legacy)
    db.commit()
    integ = _integration(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(p), []))            # A feed nic neobsahuje
    db.refresh(legacy)
    assert legacy.is_active is True and legacy.integration_id is None    # deaktivace se legacy řádku netýká

    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", 45.0)]))   # stejný product/starts/ends jako legacy
    db.refresh(legacy)
    assert legacy.is_active is True
    assert Decimal(str(legacy.promo_price)) == Decimal("55.00")      # legacy řádek NEpřevzatý/nepřepsaný

    rows = _rows(db, tenant)
    assert len(rows) == 2
    new_row = next(r for r in rows if r.id != legacy.id)
    assert new_row.integration_id == integ.id
    assert Decimal(str(new_row.promo_price)) == Decimal("45.00")


# --- nejednoznačný external_erp_id --------------------------------------------------------------

def test_ambiguous_external_erp_id_is_skipped_and_never_guessed(db, tenant):
    a = _product(db, tenant, "DUP-1", name="První")
    _product(db, tenant, "DUP-1", name="Druhý")
    integ = _integration(db, tenant)

    sync = run_sync(db, integ, _Provider(_feed_products(a), [_pp("DUP-1", 80.0)]))

    assert _rows(db, tenant) == []
    counters = _details(db, tenant, integ)["promotions"]
    assert counters["ambiguous_product"] == 1 and counters["created"] == 0
    assert sync.status == SyncStatusEnum.SUCCESS


# --- propagace na ESL jen při skutečné změně efektivní ceny --------------------------------------

def _device(db, tenant, product):
    template = ESLTemplate(tenant_id=tenant.id, name=f"Sync T {uuid.uuid4().hex[:6]}", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(template)
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 40, "width": 200, "height": 30, "font": "default", "size": 18,
                   "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    db.commit()
    hw = f"PSYNC-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
                  assigned_product_id=product.id, assigned_template_id=template.id, status=ESLStatus.UNKNOWN)
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _promo_jobs(db, tenant):
    return db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == "ERP_SYNC_PROMOTION").count()


def test_active_promotion_from_sync_updates_assigned_esl_only_when_effective_price_changes(db, tenant):
    p = _product(db, tenant, "EXT-1", base="100.00")
    device = _device(db, tenant, p)
    integ = _integration(db, tenant)
    with_promo = _Provider(_feed_products(p), [_pp("EXT-1", 80.0)])

    run_sync(db, integ, with_promo)
    db.refresh(device)
    assert device.desired_price == 80.0 and _promo_jobs(db, tenant) == 1
    assert _details(db, tenant, integ)["promotions"]["propagated_products"] == 1

    run_sync(db, integ, with_promo)                                     # beze změny -> žádný další job
    assert _promo_jobs(db, tenant) == 1

    run_sync(db, integ, _Provider(_feed_products(p), []))               # promoce zmizela -> zpět na base
    db.refresh(device)
    assert device.desired_price == 100.0 and _promo_jobs(db, tenant) == 2


@pytest.mark.parametrize("starts,ends,price", [
    (NOW + DAY, NOW + 2 * DAY, 80.0),      # budoucí — efektivní cena se nemění (až PROMO-2)
    (NOW - 2 * DAY, NOW - DAY, 80.0),      # prošlá
    (ACTIVE[0], ACTIVE[1], 100.0),         # promo == base
    (ACTIVE[0], ACTIVE[1], 130.0),         # promo > base
], ids=["future", "expired", "equal-to-base", "above-base"])
def test_promotion_that_does_not_change_effective_price_does_not_trigger_esl_update(db, tenant, starts, ends, price):
    p = _product(db, tenant, "EXT-1", base="100.00")
    device = _device(db, tenant, p)
    integ = _integration(db, tenant)

    run_sync(db, integ, _Provider(_feed_products(p), [_pp("EXT-1", price, starts, ends)]))

    assert len(_rows(db, tenant)) == 1            # promoce se uložila (vyhodnotí ji resolver)
    assert _promo_jobs(db, tenant) == 0
    db.refresh(device)
    assert device.desired_price is None


# --- REST contract --------------------------------------------------------------------------------

def test_rest_provider_get_promotions_contract(monkeypatch):
    seen = {}

    def handler(request):
        seen["path"], seen["auth"] = request.url.path, request.headers.get("authorization")
        return httpx.Response(200, json=[{
            "product_external_id": "EXT-1", "promo_price": 79.9,
            "starts_at": "2030-01-01T00:00:00+01:00", "ends_at": "2030-01-08T00:00:00+01:00",
        }])

    promotions = RESTProductProvider(
        "https://erp.example/api/", api_key="secret", resolver=_PUBLIC_DNS, transport=httpx.MockTransport(handler),
    ).get_promotions()

    assert seen == {"path": "/api/promotions", "auth": "Bearer secret"}
    assert promotions == [ProviderPromotion(
        product_external_id="EXT-1", promo_price=79.9,
        starts_at="2030-01-01T00:00:00+01:00", ends_at="2030-01-08T00:00:00+01:00",
    )]


# --- ERP-PROMO-OWNERSHIP-1: migrace a3b4c5d6e7f8 backfill SQL -----------------------------------
# `_create_schema` (conftest.py) spouští `alembic upgrade head` JEDNOU na začátku
# celé pytest session, tedy dřív, než tyto testy stihnou vytvořit svoje audit_logs
# řádky — backfill při tomto prvotním běhu proto nemá co dohledat. Testy níže proto
# spouští STEJNOU `BACKFILL_SQL` (načtenou ze souboru migrace, viz import nahoře)
# znovu, ručně, nad daty připravenými v testu — je idempotentní (`integration_id
# IS NULL` v WHERE), takže opakované spuštění nic nerozbije.

def test_backfill_assigns_integration_id_from_unambiguous_created_audit_log(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ = _integration(db, tenant)
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(promo)
    db.commit()
    db.add(AuditLog(
        tenant_id=tenant.id, timestamp=NOW, action=AuditAction.PROMOTION_CREATED,
        entity_type="Promotion", entity_id=str(promo.id), source="ERP",
        details={"integration_id": str(integ.id)},
    ))
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id == integ.id


def test_backfill_leaves_null_when_audit_log_missing(db, tenant):
    p = _product(db, tenant, "EXT-1")
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(promo)
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id is None


def test_backfill_leaves_null_when_ambiguous_conflicting_integration_ids(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(promo)
    db.commit()
    for integ in (integ_a, integ_b):
        db.add(AuditLog(
            tenant_id=tenant.id, timestamp=NOW, action=AuditAction.PROMOTION_CREATED,
            entity_type="Promotion", entity_id=str(promo.id), source="ERP",
            details={"integration_id": str(integ.id)},
        ))
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id is None


def test_backfill_leaves_null_when_referenced_integration_belongs_to_another_tenant(db, tenant):
    other = _other_tenant(db)
    p = _product(db, tenant, "EXT-1")
    foreign_integ = _integration(db, other)
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(promo)
    db.commit()
    db.add(AuditLog(
        tenant_id=tenant.id, timestamp=NOW, action=AuditAction.PROMOTION_CREATED,
        entity_type="Promotion", entity_id=str(promo.id), source="ERP",
        details={"integration_id": str(foreign_integ.id)},
    ))
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id is None


def test_backfill_leaves_null_when_integration_id_in_audit_log_is_not_a_valid_uuid(db, tenant):
    p = _product(db, tenant, "EXT-1")
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=None,
    )
    db.add(promo)
    db.commit()
    db.add(AuditLog(
        tenant_id=tenant.id, timestamp=NOW, action=AuditAction.PROMOTION_CREATED,
        entity_type="Promotion", entity_id=str(promo.id), source="ERP",
        details={"integration_id": "not-a-uuid"},
    ))
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id is None


def test_backfill_does_not_overwrite_already_owned_promotion(db, tenant):
    p = _product(db, tenant, "EXT-1")
    integ_a, integ_b = _integration(db, tenant), _integration(db, tenant)
    promo = Promotion(
        tenant_id=tenant.id, product_id=p.id, promo_price=Decimal("80.00"),
        starts_at=ACTIVE[0], ends_at=ACTIVE[1], is_active=True, integration_id=integ_a.id,
    )
    db.add(promo)
    db.commit()
    db.add(AuditLog(  # protichůdný audit záznam ukazující jinam — na už vlastněný řádek nesmí mít vliv
        tenant_id=tenant.id, timestamp=NOW, action=AuditAction.PROMOTION_CREATED,
        entity_type="Promotion", entity_id=str(promo.id), source="ERP",
        details={"integration_id": str(integ_b.id)},
    ))
    db.commit()

    _run_backfill(db)

    db.refresh(promo)
    assert promo.integration_id == integ_a.id
