"""
Promotion fáze integračního syncu (PROMO-1): provider.get_promotions() -> tabulka `promotions`.

Volá se z `sync_service.run_sync` AŽ PO product syncu a NIKDY nevyhazuje výjimku —
chyba feedu nesmí rozbít už provedený sync produktů.

Pravidla:
  - ERP-PROMO-OWNERSHIP-1: feed je autoritativní jen pro VLASTNÍ integraci
    (`integration.id`) uvnitř daného tenantu, NE pro celý tenant — jiná
    integrace téhož tenantu (např. MOCK/CSV s prázdným promotion feedem) nesmí
    matchnout, aktualizovat ani deaktivovat Promotion vlastněnou touto
    integrací. `integration_id IS NULL` (legacy/unowned, viz migrace
    a3b4c5d6e7f8) je mimo dosah KAŽDÉHO syncu — žádná integrace ho nesmí
    matchnout/převzít/deaktivovat.
  - Identita promoce: (tenant_id, integration_id, product_id, starts_at, ends_at).
    Shoda = update promo_price + is_active=True (vrací i dříve deaktivovanou),
    jinak vznik nového řádku s integration_id = integration.id. Pokud dvě
    integrace pošlou stejný (product_id, starts_at, ends_at), vzniknou DVA
    nezávislé Promotion řádky (žádný "převzetí") — mezi nimi dál rozhoduje
    stávající deterministic priorita v `get_active_promotion`
    (starts_at/created_at/id, sestupně), beze změny.
  - Produkt se resolvuje VÝHRADNĚ přes (tenant_id, external_erp_id). Neznámý nebo
    nejednoznačný (external_erp_id není UNIQUE) produkt = promoce se přeskočí.
  - Datetime bez timezone je nevalidní (žádné automatické UTC), stejně jako
    promo_price <= 0 nebo ends_at <= starts_at. Nevalidní záznam se přeskočí a
    započítá, ostatní se zpracují.
  - Produkt, ke kterému feed poslal nevalidní/nejednoznačný záznam, se při
    deaktivaci "zmizelých" promocí VYNECHÁ — nevalidní záznam není důkaz, že
    promoce skončila.
  - Ceny se propagují na ESL jen u produktů, kterým se změnila efektivní cena
    (před/po podle centrálního resolveru); jen přes existující
    propagate_price_change_to_assigned_devices.
"""
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from sqlalchemy.orm import Session

from app.models.audit import AuditAction
from app.models.integration import Integration
from app.models.product import Product, Promotion
from app.services.audit_service import write_audit_log
from app.services.integration_security import log_integration_exception
from app.models.esl import ESLDevice
from app.services.esl_update_service import _resolve_target_price, create_update_job, dispatch_update_jobs
from app.services.promotion_service import get_active_promotion
from app.services.providers.base import ProductProvider

MAX_SKIPPED_REASONS = 20
_MAX_PRICE = Decimal("9999999999.99")  # Numeric(12, 2)
_CENT = Decimal("0.01")


def _parse_aware_datetime(value) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _parse_price(value) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        price = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if not price.is_finite() or price > _MAX_PRICE:
        return None
    price = price.quantize(_CENT, rounding=ROUND_HALF_UP)
    return price if price > 0 else None


def _skip(result: dict, counter: str, external_id, reason: str) -> None:
    result[counter] += 1
    if len(result["skipped"]) < MAX_SKIPPED_REASONS:
        result["skipped"].append({"product_external_id": external_id, "reason": reason})


def sync_promotions(db: Session, integration: Integration, provider: ProductProvider) -> dict:
    """Vrací JSON-serializovatelné počítadlo (jde do ERP_SYNC_FINISHED.details['promotions'])."""
    tenant_id = integration.tenant_id
    result: dict = {
        "received": 0, "created": 0, "updated": 0, "unchanged": 0, "deactivated": 0,
        "invalid": 0, "unknown_product": 0, "ambiguous_product": 0,
        "propagated_products": 0, "propagation_errors": 0, "skipped": [], "error": None,
    }

    try:
        feed = list(provider.get_promotions())
    except Exception as exc:  # noqa: BLE001 — feed selhal: nic nedeaktivovat, nic nezapsat
        # SEC-PROD-2: jen stabilní kód (jde do IntegrationSync/audit/API); detail jen do logu.
        log_integration_exception("promotions_feed_failed", exc, integration_id=str(integration.id))
        result["error"] = "PROMOTIONS_FEED_FAILED"
        return result
    result["received"] = len(feed)

    try:
        changed_product_ids = _persist_feed(db, tenant_id, integration, feed, result, datetime.now(timezone.utc))
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        log_integration_exception("promotions_persist_failed", exc, integration_id=str(integration.id))
        result["error"] = "PROMOTIONS_PERSIST_FAILED"
        return result

    # Změny promocí jsou už commitnuté; propagace na ESL je oddělená, selhání jednoho
    # produktu nevrací zpět uložená data ani nebrání ostatním.
    # PERF-2C: job na produkt, zpracování JEDNÍM hromadným dispatchem (ohraničené chunky; v produkci
    # asynchronně). PERF-3-FIX-02B: zařízení všech změněných produktů JEDNÍM dotazem a joby v JEDNÉ
    # transakci — dřív commit + refresh za každý produkt (stovky commitů, pod zátěží desítky sekund).
    # Izolace chyby produktu: každý job ve vlastním SAVEPOINTu (chyba vrátí jen ten produkt). Joby jsou
    # durable (commit) PŘED dispatchem do Redis; selže-li commit, nedispatchuje se nic.
    created_jobs = _create_propagation_jobs(db, tenant_id, changed_product_ids, result, integration_id=str(integration.id))
    if created_jobs:
        try:
            db.commit()
        except Exception as exc:  # noqa: BLE001 — bez durable jobů žádný dispatch (drift dorovná reconcile)
            db.rollback()
            log_integration_exception("promotions_propagation_commit_failed", exc, integration_id=str(integration.id))
            result["propagated_products"] -= len(created_jobs)
            result["propagation_errors"] += len(created_jobs)
            return result
        dispatch_update_jobs(db, created_jobs)
    return result


def _create_propagation_jobs(
    db: Session, tenant_id, product_ids: list[uuid.UUID], result: dict, *, integration_id: str,
) -> list[uuid.UUID]:
    """Joby (bez commitu) pro všechna ESL tenantu přiřazená ke změněným produktům; vrací id založených jobů.
    Stejný výběr zařízení jako `create_price_propagation_job` (tenant + assigned_product_id), jen hromadně."""
    if not product_ids:
        return []
    devices_by_product: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)
    for device_id, product_id in (
        db.query(ESLDevice.id, ESLDevice.assigned_product_id)
        .filter(ESLDevice.tenant_id == tenant_id, ESLDevice.assigned_product_id.in_(product_ids))
        .order_by(ESLDevice.id)
        .all()
    ):
        devices_by_product[product_id].append(device_id)
    created: list[uuid.UUID] = []
    for product_id in product_ids:
        device_ids = devices_by_product.get(product_id)
        if not device_ids:
            result["propagated_products"] += 1  # beze změny: produkt bez ESL = propagace bez jobu
            continue
        try:
            with db.begin_nested():
                job = create_update_job(
                    db, tenant_id=tenant_id, device_ids=device_ids, requested_by=None,
                    reason="ERP_SYNC_PROMOTION", commit=False,
                )
            created.append(job.id)
            result["propagated_products"] += 1
        except Exception as exc:  # noqa: BLE001 — savepoint vrátil jen tento produkt
            log_integration_exception("promotions_propagation_product_failed", exc, integration_id=integration_id)
            result["propagation_errors"] += 1
    return created


def _persist_feed(db, tenant_id, integration, feed, result, now) -> list[uuid.UUID]:
    """Zapíše feed, commitne a vrátí id produktů, kterým se změnila efektivní cena."""
    ext_ids = {
        e.product_external_id for e in feed
        if isinstance(getattr(e, "product_external_id", None), str) and e.product_external_id
    }
    products_by_ext: dict[str, list[Product]] = defaultdict(list)
    if ext_ids:
        for p in db.query(Product).filter(Product.tenant_id == tenant_id, Product.external_erp_id.in_(ext_ids)).all():
            products_by_ext[p.external_erp_id].append(p)

    valid: dict[tuple, tuple[Product, Decimal]] = {}  # (product_id, starts_at, ends_at) -> (product, promo_price); poslední vyhrává
    protected: set[uuid.UUID] = set()  # produkty s nevalidním/nejednoznačným záznamem — nedeaktivovat
    for entry in feed:
        ext = getattr(entry, "product_external_id", None)
        if not isinstance(ext, str) or not ext:
            _skip(result, "invalid", ext, "chybí product_external_id")
            continue
        matches = products_by_ext.get(ext, [])
        if not matches:
            _skip(result, "unknown_product", ext, "produkt tohoto tenantu s tímto external_erp_id neexistuje")
            continue
        if len(matches) > 1:
            protected.update(p.id for p in matches)
            _skip(result, "ambiguous_product", ext, f"external_erp_id odpovídá {len(matches)} produktům")
            continue
        product = matches[0]

        starts_at = _parse_aware_datetime(getattr(entry, "starts_at", None))
        ends_at = _parse_aware_datetime(getattr(entry, "ends_at", None))
        price = _parse_price(getattr(entry, "promo_price", None))
        reason = None
        if starts_at is None or ends_at is None:
            reason = "starts_at/ends_at chybí, nejsou ISO datetime nebo nemají timezone"
        elif ends_at <= starts_at:
            reason = "ends_at <= starts_at"
        elif price is None:
            reason = "neplatná promo_price (musí být číslo > 0)"
        if reason:
            protected.add(product.id)
            _skip(result, "invalid", ext, reason)
            continue
        valid[(product.id, starts_at, ends_at)] = (product, price)

    existing_by_key: dict[tuple, list[Promotion]] = defaultdict(list)
    valid_product_ids = {key[0] for key in valid}
    if valid_product_ids:
        # ERP-PROMO-OWNERSHIP-1: matching je scoped na VLASTNÍ integraci —
        # `Promotion.integration_id == integration.id` vylučuje jak cizí
        # integrace (jiné id), tak legacy/unowned řádky (NULL nikdy nerovná
        # se konkrétnímu id v SQL), takže se nikdy nepřepíše/nepřevezme.
        for row in db.query(Promotion).filter(
            Promotion.tenant_id == tenant_id, Promotion.integration_id == integration.id,
            Promotion.product_id.in_(valid_product_ids),
        ).all():
            existing_by_key[(row.product_id, row.starts_at, row.ends_at)].append(row)
    matched_existing_ids = {row.id for key in valid for row in existing_by_key.get(key, [])}

    # Promoce VLASTNÍ integrace, které feed už neobsahuje (stejný scoping jako
    # matching výše) — jiné integrace ani legacy/unowned řádky se tímto syncem
    # nikdy nedeaktivují.
    stale = [
        row for row in db.query(Promotion).filter(
            Promotion.tenant_id == tenant_id, Promotion.integration_id == integration.id, Promotion.is_active.is_(True),
        ).all()
        if row.id not in matched_existing_ids and row.product_id not in protected
    ]

    # Efektivní cena PŘED změnou (podle centrálního resolveru) pro všechny dotčené produkty.
    affected: dict[uuid.UUID, Product] = {key[0]: valid[key][0] for key in valid}
    stale_product_ids = {row.product_id for row in stale} - affected.keys()
    if stale_product_ids:
        for p in db.query(Product).filter(Product.tenant_id == tenant_id, Product.id.in_(stale_product_ids)).all():
            affected[p.id] = p
    before = {pid: _resolve_target_price(p, get_active_promotion(db, tenant_id, p, now)) for pid, p in affected.items()}

    for (product_id, starts_at, ends_at), (product, price) in valid.items():
        rows = existing_by_key.get((product_id, starts_at, ends_at), [])
        if not rows:
            promotion = Promotion(
                tenant_id=tenant_id, product_id=product_id, promo_price=price,
                starts_at=starts_at, ends_at=ends_at, is_active=True, integration_id=integration.id,
            )
            db.add(promotion)
            db.flush()  # id pro audit
            result["created"] += 1
            write_audit_log(
                db, tenant_id=tenant_id, action=AuditAction.PROMOTION_CREATED,
                entity_type="Promotion", entity_id=str(promotion.id), source="ERP", commit=False,
                new_value={
                    "product_id": str(product_id), "promo_price": float(price),
                    "starts_at": starts_at.isoformat(), "ends_at": ends_at.isoformat(),
                },
                details={"integration_id": str(integration.id)},
            )
            continue
        changed = False
        for row in rows:
            if Decimal(str(row.promo_price)) != price or not row.is_active:
                row.promo_price = price
                row.is_active = True
                changed = True
        result["updated" if changed else "unchanged"] += 1

    for row in stale:
        row.is_active = False
    result["deactivated"] = len(stale)
    db.commit()

    after = {pid: _resolve_target_price(p, get_active_promotion(db, tenant_id, p, now)) for pid, p in affected.items()}
    return [pid for pid in affected if after[pid] != before[pid]]
