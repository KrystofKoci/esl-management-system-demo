import uuid
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy.orm import Session

from app.models.integration import Integration, IntegrationSync, SyncStatusEnum
from app.models.product import Product, ProductPrice, PriceSource
from app.models.esl import ESLDevice
from app.services.providers.base import ProductProvider
from app.services.audit_service import write_audit_log
from app.services.esl_update_service import create_update_job, dispatch_update_jobs
from app.services.notification_service import resolve_active_event
from app.services.promotion_sync import sync_promotions
from app.services.integration_security import ERROR_MESSAGES, log_integration_exception, public_error
from app.models.audit import AuditAction

# PERF-2D: ohraničená dávka ERP importu (řádky feedu na jednu transakci) — viz run_sync.
IMPORT_BATCH_SIZE = 500


# 8A-2B-11B: klíč zdroje -> sloupec produktu (údaje pro zákonné náležitosti cenovky; vše volitelné).
_COMPLIANCE_COLUMNS = {
    "category": "category", "package_quantity": "package_quantity", "package_unit": "package_unit",
    "price_per_unit": "price_per_unit", "country_of_origin": "country_of_origin", "quality_class": "quality_class",
    "variety": "variety", "perishable": "perishable", "listed_at": "listed_at",
    "reference_price_30d": "erp_reference_price_30d",
}
_DECIMAL_COLUMNS = {"package_quantity": Decimal("0.001"), "erp_reference_price_30d": Decimal("0.01")}


def apply_compliance_fields(product: Product, data: dict | None) -> bool:
    """Zapíše na produkt údaje, které zdroj dodal (chybějící klíč = beze změny). Vrací True, když se něco změnilo."""
    changed = False
    for key, column in _COMPLIANCE_COLUMNS.items():
        if not data or key not in data:
            continue
        value = data[key]
        if column in _DECIMAL_COLUMNS and value is not None:
            value = Decimal(str(value)).quantize(_DECIMAL_COLUMNS[column])
        if column == "price_per_unit":
            value = bool(value)
        current = getattr(product, column)
        if column in _DECIMAL_COLUMNS and current is not None:
            current = Decimal(str(current)).quantize(_DECIMAL_COLUMNS[column])
        if current != value:
            setattr(product, column, value)
            changed = True
    return changed


def run_sync(db: Session, integration: Integration, provider: ProductProvider, *, user_id: uuid.UUID | None = None) -> IntegrationSync:
    sync = IntegrationSync(
        tenant_id=integration.tenant_id,
        integration_id=integration.id,
        started_at=datetime.now(timezone.utc),
        status=SyncStatusEnum.RUNNING,
    )
    db.add(sync)
    db.commit()
    db.refresh(sync)

    write_audit_log(
        db, tenant_id=integration.tenant_id, action=AuditAction.ERP_SYNC_STARTED,
        user_id=user_id, entity_type="Integration", entity_id=str(integration.id), source=integration.type.value,
    )

    created = updated = price_changes = errors = 0
    flagged: list[dict] = []

    created_jobs: list[uuid.UUID] = []
    # Hodnoty integrace do lokálních proměnných — commit dávky by jinak expiroval `integration`
    # a každé další čtení atributu by znamenalo SELECT.
    tenant_id = integration.tenant_id
    max_change_pct = integration.max_auto_price_change_percent
    try:
        products = provider.get_products()
        # PERF-2C: produkty tenantu podle external_erp_id dávkovým dotazem (dřív SELECT na každý řádek
        # feedu). Při (nekonzistentních) duplicitách external_erp_id se použije první podle id —
        # deterministicky; nově založené produkty se do mapy doplňují, jako by je našel další SELECT.
        #
        # PERF-2D: feed se zpracovává v ohraničených dávkách (IMPORT_BATCH_SIZE řádků). Produkty dávky
        # se načtou JEDNÍM dotazem až PO commitu předchozí dávky (žádné expirované objekty -> žádný
        # reload produkt po produktu), zařízení přiřazená ke změněným produktům dávky JEDNÍM dotazem
        # a cenové změny + ProductPrice + audit + update joby dávky se commitnou JEDNOU (dřív commit
        # za každou změnu přes create_update_job -> expirace celé identity mapy). Každá commitnutá
        # cenová změna tak má svůj job v téže transakci; dispatch až po commitu celého syncu.
        by_external_id: dict[str, Product] = {}
        for start in range(0, len(products), IMPORT_BATCH_SIZE):
            batch = products[start:start + IMPORT_BATCH_SIZE]
            missing = {p.external_id for p in batch} - by_external_id.keys()
            if missing:
                for row in (
                    db.query(Product)
                    .filter(Product.tenant_id == tenant_id, Product.external_erp_id.in_(missing))
                    .order_by(Product.id)
                    .all()
                ):
                    by_external_id.setdefault(row.external_erp_id, row)
            changed_product_ids: list[uuid.UUID] = []
            for p in batch:
                existing = by_external_id.get(p.external_id)
                if not existing:
                    existing = Product(
                        tenant_id=tenant_id,
                        external_erp_id=p.external_id,
                        ean=p.ean,
                        sku=p.sku,
                        name=p.name,
                        base_price=p.price,
                        currency=p.currency,
                        unit_price=p.unit_price,
                        unit_price_unit=p.unit_price_unit,
                    )
                    apply_compliance_fields(existing, p.compliance)
                    db.add(existing)
                    db.flush()
                    by_external_id[p.external_id] = existing
                    created += 1
                    continue

                updated += 1
                # 8A-2B-11B: údaje pro zákonné náležitosti (jen dodané klíče); změna musí dojít na cenovky.
                if apply_compliance_fields(existing, p.compliance):
                    changed_product_ids.append(existing.id)
                old_price = float(existing.base_price)
                new_price = p.price
                if old_price > 0:
                    change_pct = abs(new_price - old_price) / old_price * 100
                else:
                    change_pct = 0

                # Ochrana proti podezřelé cenové změně (spec bod 25) — konfigurovatelný threshold.
                if change_pct > max_change_pct:
                    flagged.append({
                        "product_id": str(existing.id), "product_name": existing.name,
                        "old_price": old_price, "new_price": new_price, "change_percent": round(change_pct, 1),
                    })
                    errors += 1
                    continue

                if new_price != old_price:
                    now = datetime.now(timezone.utc)
                    db.add(ProductPrice(
                        tenant_id=tenant_id, product_id=existing.id,
                        old_price=old_price, new_price=new_price, currency=p.currency,
                        effective_from=now, source=PriceSource.ERP,
                        changed_by=None, changed_at=now, is_applied=True,
                    ))
                    existing.base_price = new_price
                    price_changes += 1
                    write_audit_log(
                        db, tenant_id=tenant_id, action=AuditAction.PRICE_CHANGED,
                        entity_type="Product", entity_id=str(existing.id), source="ERP", commit=False,
                        old_value={"price": old_price}, new_value={"price": new_price},
                    )
                    changed_product_ids.append(existing.id)

            # Propaguj ERP cenové změny dávky na všechna ESL přiřazená k těmto produktům (spec bod
            # 24-25: sync se musí projevit na cenovkách, ne jen v DB). Jeden job na produkt (beze
            # změny), zpracování hromadně po uložení syncu (dispatch_update_jobs — v produkci
            # asynchronně, request nečeká na tisíce ESL).
            if changed_product_ids:
                devices_by_product: dict[uuid.UUID, list[uuid.UUID]] = {}
                for product_id, device_id in (
                    db.query(ESLDevice.assigned_product_id, ESLDevice.id)
                    .filter(ESLDevice.tenant_id == tenant_id, ESLDevice.assigned_product_id.in_(changed_product_ids))
                    .order_by(ESLDevice.id)
                    .all()
                ):
                    devices_by_product.setdefault(product_id, []).append(device_id)
                for product_id in dict.fromkeys(changed_product_ids):
                    device_ids = devices_by_product.get(product_id)
                    if device_ids:
                        esl_job = create_update_job(
                            db, tenant_id=tenant_id, device_ids=device_ids, requested_by=None,
                            reason="ERP_SYNC", commit=False,
                        )
                        created_jobs.append(esl_job.id)
            db.commit()

        sync.status = SyncStatusEnum.SUCCESS if errors == 0 else SyncStatusEnum.FAILED
        sync.imported_products = len(products)
        sync.created_products = created
        sync.updated_products = updated
        sync.price_changes = price_changes
        sync.errors = errors
        sync.flagged_price_changes = flagged
        sync.ended_at = datetime.now(timezone.utc)
        db.commit()
        if created_jobs:
            dispatch_update_jobs(db, created_jobs)
            created_jobs = []  # už dispatchnuté — except větev níže je nesmí poslat znovu

        # Promotion fáze AŽ PO product syncu (PROMO-1). Nikdy nevyhazuje: chyba feedu
        # nesmí zvrátit už commitnutý sync produktů ani změnit jeho status — jen se
        # zaznamená do error_details a do audit details.
        promotions = sync_promotions(db, integration, provider)
        if promotions["error"]:
            # SEC-PROD-2: promotions["error"] je stabilní kód (viz promotion_sync), ne text výjimky.
            sync.error_details = list(sync.error_details or []) + [{
                "stage": "promotions", "code": promotions["error"],
                "error": ERROR_MESSAGES.get(promotions["error"], ERROR_MESSAGES["INTEGRATION_SYNC_FAILED"]),
            }]
            db.commit()

        write_audit_log(
            db, tenant_id=integration.tenant_id,
            action=AuditAction.ERP_SYNC_FINISHED if errors == 0 else AuditAction.ERP_SYNC_FAILED,
            user_id=user_id, entity_type="Integration", entity_id=str(integration.id),
            source=integration.type.value, success=(errors == 0),
            details={
                "created": created, "updated": updated, "price_changes": price_changes, "flagged": len(flagged),
                "promotions": promotions,
            },
        )
    except Exception as exc:  # noqa: BLE001
        # SEC-PROD-2: klient/IntegrationSync/audit dostanou jen stabilní kód + obecnou zprávu;
        # interní detail (cesty, hostname, IP, socket chyby) jen do redigovaného logu.
        # PERF-2D: necommitnutá (rozpracovaná) dávka se zahodí — commitnuté dávky mají ke každé
        # cenové změně i svůj update job; změna bez jobu se tak do DB nedostane. (Dřív se
        # rozpracovaná změna commitla níže bez jobu a po DB chybě commit selhal na PendingRollback.)
        db.rollback()
        log_integration_exception("integration_sync_failed", exc, integration_id=str(integration.id),
                                  tenant_id=str(integration.tenant_id))
        safe = public_error(exc)
        sync.status = SyncStatusEnum.FAILED
        sync.errors += 1
        sync.error_details = [safe]
        sync.ended_at = datetime.now(timezone.utc)
        db.commit()
        write_audit_log(
            db, tenant_id=integration.tenant_id, action=AuditAction.ERP_SYNC_FAILED,
            user_id=user_id, entity_type="Integration", entity_id=str(integration.id),
            success=False, details={"error_code": safe["code"]},
        )
        # Joby commitnutých dávek (cenové změny v nich už platí) se zpracují i po pozdější chybě;
        # selhání enqueue převezme stale-QUEUED redispatch sweeper (PERF-2C).
        if created_jobs:
            try:
                dispatch_update_jobs(db, created_jobs)
            except Exception:  # noqa: BLE001
                db.rollback()
                log_integration_exception("integration_sync_dispatch_failed", exc, integration_id=str(integration.id),
                                          tenant_id=str(integration.tenant_id))

    # RECOVERY-2: úspěšný sync (SUCCESS = errors == 0) TÉTO integrace vyřeší její
    # otevřený ERP_SYNC_FAILED incident — přesný klíč (tenant, Integration, id),
    # takže SUCCESS jiné integrace ani částečný úspěch (FAILED) nic nevyřeší.
    # Zde (ne v API routě), aby to platilo pro každý spouštěč run_sync.
    if sync.status == SyncStatusEnum.SUCCESS and resolve_active_event(
        db, tenant_id=integration.tenant_id, event_type="ERP_SYNC_FAILED",
        entity_type="Integration", entity_id=str(integration.id),
    ):
        db.commit()

    db.refresh(sync)
    return sync
