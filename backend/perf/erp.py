"""
PERF-2C: ERP fan-out benchmark (NEPRODUKČNÍ). Volá KANONICKÝ `sync_service.run_sync` (stejná cesta
jako POST /api/integrations/{id}/sync) se syntetickým in-memory providerem nad reálnými produkty
největšího tenantu izolované bench DB. Měří dobu "requestu" (run_sync), vzniklé joby/položky a —
s `--wait` — dobu do zpracování + readback potvrzení všech vzniklých položek (asynchronní fan-out).

Scénáře (v tomto pořadí, stejná data pro BEFORE i AFTER):
  E1 price change import   — 10 % katalogu zdraží o 3 % (propagace na přiřazená ESL)
  E2 repeated identical    — stejný feed znovu (žádná změna -> žádné joby)
  E3 promotion activation  — 5 % katalogu dostane aktivní ERP promoci (-15 %)
  E4 repeated promotions   — stejný feed promocí znovu
  E5 promotion changed     — tytéž promoce s jinou cenou (-25 %)
  E6 promotion removal     — prázdný feed promocí (deaktivace -> návrat na base)
  E7 overridden by campaign— aktivní MANUAL kampaň na tytéž produkty, pak znovu promoce (campaign vyhrává)
"""
from __future__ import annotations

import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from perf.instrument import write_result
from perf.run import dataset, diff_outcomes, measure, open_db, outcome_counts, pgss_reset, pgss_top, q1, rows

PENDING = "('QUEUED','PROCESSING')"


class BenchProvider:
    """Minimální ProductProvider (duck-typed) — jen data, žádná síť."""

    def __init__(self, products, promotions):
        self._products = products
        self._promotions = promotions

    def get_products(self):
        return list(self._products)

    def get_product(self, external_id):
        return next((p for p in self._products if p.external_id == external_id), None)

    def get_prices(self):
        return list(self._products)

    def get_stores(self):
        return []

    def get_promotions(self):
        return list(self._promotions)

    def sync(self):
        return {}


def wait_items_done(db, since: datetime, reasons: tuple[str, ...], timeout: int) -> dict:
    """Čeká, až žádná položka jobů (reason in reasons, vytvořených od `since`) není QUEUED/PROCESSING."""
    start = time.perf_counter()
    reason_list = ",".join(f"'{r}'" for r in reasons)
    sql_pending = (f"SELECT count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id "
                   f"WHERE j.reason IN ({reason_list}) AND j.created_at >= :s AND i.status IN {PENDING}")
    max_pending = 0
    while True:
        pending = q1(db, sql_pending, s=since)
        db.commit()
        max_pending = max(max_pending, pending)
        if pending == 0 or time.perf_counter() - start > timeout:
            break
        time.sleep(0.5)
    status = {s: c for s, c in rows(db, f"""
        SELECT i.status, count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
        WHERE j.reason IN ({reason_list}) AND j.created_at >= :s GROUP BY 1""", s=since)}
    confirmed = q1(db, f"""
        SELECT count(DISTINCT d.id) FROM esl_devices d JOIN esl_update_job_items i ON i.esl_device_id=d.id
        JOIN esl_update_jobs j ON j.id=i.job_id WHERE j.reason IN ({reason_list}) AND j.created_at >= :s
        AND i.status='SUCCESS' AND d.sync_status='IN_SYNC'""", s=since)
    return {"time_to_processed_s": round(time.perf_counter() - start, 2), "max_pending_seen": max_pending,
            "item_status": status, "devices_confirmed_in_sync": confirmed, "timed_out": pending != 0}


def wl_erp(args) -> None:
    from app.models.integration import Integration
    from app.models.product import Product
    from app.services.providers.base import ProviderProduct, ProviderPromotion
    from app.services.sync_service import run_sync

    db, engine = open_db()
    info = {"dataset": dataset(db), "wait": args.wait}
    tenant_id = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    products = db.query(Product).filter(Product.tenant_id == tenant_id).order_by(Product.external_erp_id).all()
    integration = db.query(Integration).filter(Integration.tenant_id == tenant_id).first()
    integration_id = integration.id
    rng = random.Random(21)
    catalog = [(p.external_erp_id, p.ean, p.sku, p.name, float(p.base_price), p.id) for p in products]
    db.expunge_all()
    changed = set(x[0] for x in rng.sample(catalog, max(1, len(catalog) // 10)))
    promo_targets = rng.sample(catalog, max(1, len(catalog) // 20))
    now = datetime.now(timezone.utc)
    starts, ends = (now - timedelta(hours=1)).isoformat(), (now + timedelta(days=5)).isoformat()

    def feed(price_factor):
        return [ProviderProduct(external_id=e, ean=ean, sku=sku, name=name,
                                price=round(price * price_factor, 2) if e in changed else price)
                for e, ean, sku, name, price, _pid in catalog]

    def promos(factor):
        return [ProviderPromotion(product_external_id=e, promo_price=round(price * factor, 2),
                                  starts_at=starts, ends_at=ends) for e, _ean, _sku, _n, price, _pid in promo_targets]

    base_feed = feed(1.03)
    scenarios = []

    def run(label, product_feed, promo_feed):
        pgss_reset(db)
        before = outcome_counts(db)
        since = datetime.now(timezone.utc)
        integ = db.get(Integration, integration_id)
        provider = BenchProvider(product_feed, promo_feed)
        m = measure(db, engine, lambda: _sync_summary(run_sync(db, integ, provider)), label=label)
        m["outcomes"] = diff_outcomes(before, outcome_counts(db))
        if args.wait:
            m["processing"] = wait_items_done(db, since, ("ERP_SYNC", "ERP_SYNC_PROMOTION"), args.timeout)
        m["pg_stat_statements_top"] = pgss_top(db, 8)
        m.pop("top_sql_shapes", None)
        scenarios.append(m)
        proc = m.get("processing", {})
        print(f"[bench] {label:34s} request {m['wall_s']:>7} s  jobs+{m['outcomes']['jobs']:<5} "
              f"items+{m['outcomes']['job_items']:<5} sql={m['sql_statements']:<6} processed "
              f"{proc.get('time_to_processed_s', '-')} s confirmed={proc.get('devices_confirmed_in_sync', '-')}", flush=True)
        db.expunge_all()

    run("E1 price change import", base_feed, [])
    run("E2 repeated identical import", base_feed, [])
    run("E3 promotion activation", base_feed, promos(0.85))
    run("E4 repeated identical promotions", base_feed, promos(0.85))
    run("E5 promotion price changed", base_feed, promos(0.75))
    run("E6 promotion removal", base_feed, [])
    _campaign_over(db, tenant_id, promo_targets)
    run("E7 promotion overridden by campaign", base_feed, promos(0.8))
    write_result(f"erp-{info['dataset']['devices']}", {**info, "scenarios": scenarios})
    db.close()


def _sync_summary(sync) -> dict:
    return {"status": sync.status.value, "imported": sync.imported_products, "price_changes": sync.price_changes,
            "errors": sync.errors}


def _campaign_over(db, tenant_id, targets) -> None:
    """Aktivní MANUAL kampaň na všech prodejnách tenantu pro produkty z promo feedu (MANUAL > ERP)."""
    from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore

    now = datetime.now(timezone.utc)
    cid = uuid.uuid4()
    db.add(PromotionCampaign(id=cid, tenant_id=tenant_id, name="PERF-2C ERP override", status="SCHEDULED",
                             starts_at=now - timedelta(hours=2), ends_at=now + timedelta(days=5), background="RED",
                             display_options={}, source="MANUAL", version=1))
    db.flush()
    for (sid,) in rows(db, "SELECT id FROM stores WHERE tenant_id=:t", t=tenant_id):
        db.add(PromotionCampaignStore(tenant_id=tenant_id, campaign_id=cid, store_id=sid))
    for _e, _ean, _sku, _n, price, pid in targets:
        db.add(PromotionCampaignItem(tenant_id=tenant_id, campaign_id=cid, product_id=pid,
                                     promo_price=round(price * 0.7, 2)))
    db.commit()
