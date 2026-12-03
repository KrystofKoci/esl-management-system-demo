"""
8A-SCALE-1G: inkrementální periodické úlohy (ADR 8A-SCALE-1G/3).

Minutové úlohy, které dřív každou minutu přepočítávaly celou množinu (všechna zařízení s promocí, všechna zařízení
kampaní, všechny dvojice prodejna × produkt), pracují s množinou ŘÍZENOU ZMĚNAMI:

    kandidáti běhu = změny od watermarku (indexy na updated_at / starts_at / ends_at; DB triggery udržují updated_at
                     i při přímém SQL)  ∪  další dávka ROLUJÍCÍHO PRŮCHODU (kurzor podle klíče, PERIODIC_SWEEP_BATCH
                     na běh — pojistka pro cokoliv, co detekce změn nevidí; celá množina se projde za
                     ~množina / dávka běhů)

Watermark = začátek posledního úspěšného běhu; změny se hledají od watermarku mínus PERIODIC_CHANGE_MARGIN_SECONDS
(zápis, jehož transakce začala před watermarkem a commitnula po něm, má updated_at starší než watermark).
Opakované zpracování je idempotentní (úlohy porovnávají cíl se stavem). Stav kurzorů = tabulka
`periodic_task_cursors` (jen čas a klíč, žádná obchodní data).

Zpracování po částech (PERIODIC_CHUNK): čtení v krátké transakci, výpočet v Pythonu MIMO transakci (ORM objekty
odpojené), zápis v krátké transakci. Žádná transakce periodické úlohy nedrží zámky ani spojení během výpočtu.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PG_UUID
from sqlalchemy.orm import Session

from app.core.config import settings

logger = logging.getLogger(__name__)

_LOAD = text("SELECT watermark, sweep_key FROM periodic_task_cursors WHERE name = :name")
_SAVE = text("""
INSERT INTO periodic_task_cursors (name, watermark, sweep_key, sweep_completed_at, updated_at)
VALUES (:name, :watermark, :sweep_key, :completed, now())
ON CONFLICT (name) DO UPDATE SET watermark = COALESCE(EXCLUDED.watermark, periodic_task_cursors.watermark),
       sweep_key = EXCLUDED.sweep_key,
       sweep_completed_at = COALESCE(EXCLUDED.sweep_completed_at, periodic_task_cursors.sweep_completed_at),
       updated_at = now()
""")


@dataclass
class Cursor:
    name: str
    watermark: datetime | None
    sweep_key: str | None


def load_cursor(db: Session, name: str) -> Cursor:
    row = db.execute(_LOAD, {"name": name}).first()
    db.rollback()
    return Cursor(name, row.watermark if row else None, row.sweep_key if row else None)


def save_cursor(db: Session, name: str, *, watermark: datetime | None, sweep_key: str | None, completed: bool) -> None:
    db.execute(_SAVE, {"name": name, "watermark": watermark, "sweep_key": sweep_key,
                       "completed": datetime.now(timezone.utc) if completed else None})
    db.commit()


def since(cursor: Cursor, now: datetime) -> datetime:
    """Od kdy hledat změny. Bez watermarku (první běh) = od teď mínus rezerva — celou množinu pokryje průchod."""
    base = cursor.watermark or now
    return base - timedelta(seconds=settings.PERIODIC_CHANGE_MARGIN_SECONDS)


def chunks(items: list, size: int | None = None):
    size = size or settings.PERIODIC_CHUNK
    for start in range(0, len(items), size):
        yield items[start:start + size]


def release(db: Session) -> None:
    """Ukončí transakci, kterou otevřel výpočet (líné načtení šablony / promoce) — objekty v mezipaměti zůstanou
    odpojené s načtenými atributy. Volá se po výpočtu každého prvku, takže transakce trvá jen jeden dotaz."""
    if db.in_transaction():
        db.expunge_all()
        db.rollback()


# --- detekce změn (vše na tenant; indexy z migrace 8A-SCALE-1G) -------------------------------------------------

_PROMOTION_PRODUCTS = text("""
SELECT DISTINCT product_id FROM promotions
WHERE tenant_id = :tenant AND (updated_at > :since OR (starts_at > :since AND starts_at <= :now)
                               OR (ends_at > :since AND ends_at <= :now))
""")
_CHANGED_PRODUCTS = text("SELECT id FROM products WHERE tenant_id = :tenant AND updated_at > :since")
_CAMPAIGN_PAIRS = text("""
SELECT DISTINCT s.store_id, i.product_id FROM promotion_campaigns c
JOIN promotion_campaign_stores s ON s.campaign_id = c.id AND s.tenant_id = c.tenant_id
JOIN promotion_campaign_items i ON i.campaign_id = c.id AND i.tenant_id = c.tenant_id
WHERE c.tenant_id = :tenant AND (c.updated_at > :since OR (c.starts_at > :since AND c.starts_at <= :now)
                                 OR (c.ends_at > :since AND c.ends_at <= :now))
""")
_DEVICES_OF_PRODUCTS = text("""
SELECT id FROM esl_devices WHERE tenant_id = :tenant AND assigned_product_id = ANY(:products)
""").bindparams(bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))))
_DEVICES_OF_PAIRS = text("""
SELECT d.id FROM esl_devices d JOIN unnest(:stores, :products) AS p(store_id, product_id)
     ON d.store_id = p.store_id AND d.assigned_product_id = p.product_id
WHERE d.tenant_id = :tenant
""").bindparams(bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))),
                bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))))
# 8A-SCALE-2F: 50 produktů ≈ 4 200 cenovek na část (100 produktů = 4 400 bloků heapu trvalo pod zátěží S2 1,07 s).
_PAIRS_CHUNK = 50
_PAIRS_OF_PRODUCTS = text("""
SELECT DISTINCT store_id, assigned_product_id FROM esl_devices
WHERE tenant_id = :tenant AND store_id IS NOT NULL AND assigned_product_id = ANY(:products)
""").bindparams(bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))))


def promotion_products(db: Session, tenant_id: uuid.UUID, since_at: datetime, now: datetime) -> set:
    """Produkty, jejichž ERP promoce se od `since_at` změnila, začala nebo skončila."""
    return {row[0] for row in db.execute(_PROMOTION_PRODUCTS, {"tenant": tenant_id, "since": since_at, "now": now})}


def changed_products(db: Session, tenant_id: uuid.UUID, since_at: datetime) -> set:
    return {row[0] for row in db.execute(_CHANGED_PRODUCTS, {"tenant": tenant_id, "since": since_at})}


def campaign_pairs(db: Session, tenant_id: uuid.UUID, since_at: datetime, now: datetime) -> set:
    """(prodejna, produkt) kampaní, které se od `since_at` změnily, začaly nebo skončily."""
    return {(row[0], row[1]) for row in db.execute(_CAMPAIGN_PAIRS, {"tenant": tenant_id, "since": since_at, "now": now})}


def devices_of_products(db: Session, tenant_id: uuid.UUID, products: set) -> set:
    """Zařízení daných produktů — po částech _PAIRS_CHUNK produktů, každá část vlastní krátká transakce (8A-SCALE-2F,
    ADR 8A-SCALE-2F/4: změna 600 produktů = ~50 000 zařízení jedním dotazem, 23 000 bloků heapu, pod zátěží S2 1,3 s)."""
    devices: set = set()
    for chunk in chunks(sorted(products, key=str), _PAIRS_CHUNK):
        devices |= {row[0] for row in db.execute(_DEVICES_OF_PRODUCTS, {"tenant": tenant_id, "products": chunk})}
        db.rollback()
    return devices


def devices_of_pairs(db: Session, tenant_id: uuid.UUID, pairs: set) -> set:
    if not pairs:
        return set()
    stores, products = zip(*pairs)
    return {row[0] for row in db.execute(_DEVICES_OF_PAIRS, {"tenant": tenant_id, "stores": list(stores),
                                                             "products": list(products)})}


def pairs_of_products(db: Session, tenant_id: uuid.UUID, products: set) -> set:
    """Dvojice (prodejna, produkt) s cenovkou pro dané produkty — po částech PERIODIC_CHUNK produktů, každá část
    vlastní krátká transakce (změna celého katalogu = desítky tisíc dvojic; jeden dotaz držel transakci ~2 s)."""
    pairs: set = set()
    # Část _PAIRS_CHUNK produktů (500 produktů = 16 600 řádků trvalo pod zátěží S1 přes 1 s).
    for chunk in chunks(sorted(products, key=str), _PAIRS_CHUNK):
        pairs |= {(row[0], row[1]) for row in db.execute(_PAIRS_OF_PRODUCTS, {"tenant": tenant_id, "products": chunk})}
        db.rollback()
    return pairs


def sweep(db: Session, cursor: Cursor, statement, params: dict, *, key_columns: int = 1) -> tuple[list, str | None, bool]:
    """
    Další dávka rolujícího průchodu: `statement` vybere nejvýš `:limit` klíčů větších než `:after0[, :after1]`
    (seřazeně). Vrací (klíče, nový kurzor, dokončeno). Po poslední dávce průchod začne znovu od začátku.
    """
    limit = settings.PERIODIC_SWEEP_BATCH
    rows = db.execute(statement, {**params, "limit": limit, **_after_params(cursor.sweep_key, key_columns)}).all()
    db.rollback()
    keys = [tuple(row) if key_columns > 1 else row[0] for row in rows]
    done = len(keys) < limit
    last = None if done or not keys else "|".join(str(v) for v in (keys[-1] if key_columns > 1 else (keys[-1],)))
    return keys, last, done


_ZERO = "00000000-0000-0000-0000-000000000000"


def _after_params(after: str | None, key_columns: int) -> dict:
    parts = after.split("|") if after else [_ZERO] * key_columns
    return {f"after{index}": uuid.UUID(value) for index, value in enumerate(parts)}


def _active_tenants(db: Session) -> list:
    rows = db.execute(text("SELECT id FROM tenants WHERE is_active ORDER BY id")).all()
    db.rollback()
    return [row[0] for row in rows]


def _merge(total: dict, part: dict) -> None:
    for key, value in part.items():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            total[key] = total.get(key, 0) + value


def _swept(db: Session, name: str, statement, params: dict, *, limit: int, key_columns: int = 1,
           windowed: bool = False) -> list:
    """Dávka rolujícího průchodu s vlastním kurzorem `name` (uloží se hned — průchod postupuje i při chybě části).
    `windowed`: dotaz omezuje LIMITem surové řádky (okno po indexu) a vrací za klíči jejich počet — průchod je
    hotový podle okna, ne podle počtu (deduplikovaných) klíčů (ADR 8A-SCALE-1G/14)."""
    cursor = load_cursor(db, name)
    rows = db.execute(statement, {**params, "limit": limit, **_after_params(cursor.sweep_key, key_columns)}).all()
    db.rollback()
    keys = [tuple(row[:key_columns]) if key_columns > 1 else row[0] for row in rows]
    window = (rows[0][key_columns] if rows else 0) if windowed else len(keys)
    done = window < limit
    last = None if done or not keys else "|".join(str(v) for v in (keys[-1] if key_columns > 1 else (keys[-1],)))
    save_cursor(db, name, watermark=None, sweep_key=last, completed=done)
    return keys


# --- reconcile_promotion_prices ---------------------------------------------------------------------------------

_PROMO_PRODUCTS_SWEEP = text("""
SELECT DISTINCT product_id FROM promotions WHERE tenant_id = :tenant AND product_id > :after0
ORDER BY product_id LIMIT :limit
""")


def run_promotion_reconcile(db: Session, *, now: datetime | None = None) -> dict:
    """Zařízení produktů, jejichž promoce se od watermarku změnila / začala / skončila, + dávka produktů s promocí
    (rolující průchod). `reconcile_promotion_prices` po částech PERIODIC_CHUNK zařízení."""
    from app.services.esl_update_service import reconcile_promotion_prices

    now = now or datetime.now(timezone.utc)
    cursor = load_cursor(db, "reconcile_promotion_prices")
    since_at = since(cursor, now)
    result: dict = {"tenants": 0, "changed_products": 0, "swept_products": 0, "candidates": 0}
    for tid in _active_tenants(db):
        changed = promotion_products(db, tid, since_at, now)
        swept = set(_swept(db, f"reconcile_promotion_prices:{tid}", _PROMO_PRODUCTS_SWEEP, {"tenant": tid},
                           limit=max(1, settings.PERIODIC_SWEEP_BATCH // 50)))
        devices = sorted(devices_of_products(db, tid, changed | swept), key=str)
        db.rollback()
        result["tenants"] += 1
        result["changed_products"] += len(changed)
        result["swept_products"] += len(swept)
        result["candidates"] += len(devices)
        for chunk in chunks(devices):
            _merge(result, reconcile_promotion_prices(db, now=now, tenant_id=tid, device_ids=chunk))
    save_cursor(db, cursor.name, watermark=now, sweep_key=None, completed=False)
    return result


# --- reconcile_campaign_render_state ----------------------------------------------------------------------------

# 8A-SCALE-2F (ADR 8A-SCALE-2F/4): každá větev má vlastní ORDER BY id LIMIT — prvních :limit ID sjednocení leží mezi
# prvními :limit ID každé větve, výsledek je stejný. Větev aplikovaných akcí pak čte jen :limit položek indexu
# ix_esl_devices_applied_promo_sweep v pořadí, ne všechna zařízení s akcí (25 000 → heap 14 000 bloků, pod zátěží 1,7 s).
_CAMPAIGN_DEVICES_SWEEP = text("""
SELECT id FROM (
    (SELECT d.id FROM esl_devices d WHERE d.tenant_id = :tenant AND d.applied_promo AND d.id > :after0
     ORDER BY d.id LIMIT :limit)
    UNION
    (SELECT d.id FROM promotion_campaigns c
     JOIN promotion_campaign_stores s ON s.campaign_id = c.id AND s.tenant_id = c.tenant_id
     JOIN promotion_campaign_items i ON i.campaign_id = c.id AND i.tenant_id = c.tenant_id
     JOIN esl_devices d ON d.tenant_id = c.tenant_id AND d.store_id = s.store_id AND d.assigned_product_id = i.product_id
     WHERE c.tenant_id = :tenant AND c.status = 'SCHEDULED' AND c.starts_at <= now() AND c.ends_at > now() AND d.id > :after0
     ORDER BY d.id LIMIT :limit)
) x ORDER BY id LIMIT :limit
""")


def run_campaign_reconcile(db: Session, *, now: datetime | None = None) -> dict:
    """Zařízení kampaní, které se od watermarku změnily / začaly / skončily, a produktů se změněnou ERP promocí, +
    dávka kandidátní množiny (aplikovaná akce nebo aktivní kampaň, rolující průchod podle ID)."""
    from app.services.esl_update_service import reconcile_campaign_render_state

    now = now or datetime.now(timezone.utc)
    cursor = load_cursor(db, "reconcile_campaign_render_state")
    since_at = since(cursor, now)
    result: dict = {"tenants": 0, "changed": 0, "swept": 0}
    for tid in _active_tenants(db):
        changed = devices_of_pairs(db, tid, campaign_pairs(db, tid, since_at, now))
        changed |= devices_of_products(db, tid, promotion_products(db, tid, since_at, now))
        db.rollback()
        swept = set(_swept(db, f"reconcile_campaign_render_state:{tid}", _CAMPAIGN_DEVICES_SWEEP, {"tenant": tid},
                           limit=settings.PERIODIC_SWEEP_BATCH))
        devices = sorted(changed | swept, key=str)
        result["tenants"] += 1
        result["changed"] += len(changed)
        result["swept"] += len(swept)
        for chunk in chunks(devices):
            _merge(result, reconcile_campaign_render_state(db, now=now, tenant_id=tid, device_ids=chunk))
    save_cursor(db, cursor.name, watermark=now, sweep_key=None, completed=False)
    return result


# --- observe_selling_prices -------------------------------------------------------------------------------------

# Okno :limit cenovek po indexu (store_id, assigned_product_id), deduplikace až v okně: cena úměrná dávce, ne zbytku
# tabulky (DISTINCT … LIMIT agregoval všechny řádky za kurzorem — při 100k ~1 s pod zátěží, ADR 8A-SCALE-1G/14).
# Dvojice rozdělená hranicí okna je už zaznamenaná; kurzor „> dvojice" přeskočí jen její další cenovky.
_PAIRS_SWEEP = text("""
WITH w AS (
    SELECT store_id, assigned_product_id FROM esl_devices
    WHERE tenant_id = :tenant AND store_id IS NOT NULL AND assigned_product_id IS NOT NULL
      AND (store_id, assigned_product_id) > (:after0, :after1)
    ORDER BY store_id, assigned_product_id LIMIT :limit
)
SELECT DISTINCT store_id, assigned_product_id, (SELECT count(*) FROM w) AS window_rows FROM w
ORDER BY store_id, assigned_product_id
""")
_PAIRS_OF_PAIRS = text("""
SELECT DISTINCT d.store_id, d.assigned_product_id FROM esl_devices d
JOIN unnest(:stores, :products) AS p(store_id, product_id) ON d.store_id = p.store_id AND d.assigned_product_id = p.product_id
WHERE d.tenant_id = :tenant
""").bindparams(bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))),
                bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))))


def run_selling_price_observation(db: Session, *, now: datetime | None = None) -> dict:
    """Dvojice (prodejna, produkt) s cenovkou, jejichž vstup výsledné ceny se od watermarku změnil (cena produktu,
    ERP promoce, kampaň), + dávka všech dvojic (rolující průchod — i nově přiřazené cenovky). Začátek akce se do
    historie datuje přesně (record_effective_prices), změna ceny produktu okamžikem zjištění jako dřív."""
    from app.services.pricing_service import observe_selling_prices

    now = now or datetime.now(timezone.utc)
    cursor = load_cursor(db, "observe_selling_prices")
    since_at = since(cursor, now)
    pairs_by_tenant: dict = {}
    result_changes = {"changed_pairs": 0, "swept_pairs": 0}
    for tid in _active_tenants(db):
        products = changed_products(db, tid, since_at)
        db.rollback()                      # každý dotaz detekce vlastní krátká transakce
        products |= promotion_products(db, tid, since_at, now)
        db.rollback()
        pairs = pairs_of_products(db, tid, products)
        campaign = campaign_pairs(db, tid, since_at, now)
        db.rollback()
        if campaign:
            stores, products_ = zip(*campaign)
            pairs |= {(row[0], row[1]) for row in db.execute(
                _PAIRS_OF_PAIRS, {"tenant": tid, "stores": list(stores), "products": list(products_)})}
        db.rollback()
        swept = set(_swept(db, f"observe_selling_prices:{tid}", _PAIRS_SWEEP, {"tenant": tid},
                           limit=settings.PERIODIC_SWEEP_BATCH, key_columns=2, windowed=True))
        result_changes["changed_pairs"] += len(pairs)
        result_changes["swept_pairs"] += len(swept)
        pairs_by_tenant[tid] = pairs | swept
    result = observe_selling_prices(db, now=now, pairs_by_tenant=pairs_by_tenant)
    result.update(result_changes)
    save_cursor(db, cursor.name, watermark=now, sweep_key=None, completed=False)
    return result
