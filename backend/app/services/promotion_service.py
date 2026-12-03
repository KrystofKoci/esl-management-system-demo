"""
JEDINÁ definice "aktivní promoce produktu" (PROMO-1). Cena na ESL (`desired_price`)
i render dostávají výsledek TOHOTO resolveru — nikde jinde se aktivní promoce
nevyhodnocuje.

Aktivní promoce musí splnit SOUČASNĚ:
  - Promotion.tenant_id == tenant_id            (a produkt patří témuž tenantu)
  - Promotion.product_id == product.id
  - Promotion.is_active is True
  - starts_at <= now < ends_at                  (začátek včetně, konec vyjma)
  - promo_price > 0
  - promo_price < product.base_price            (promoce, která cenu nesnižuje, se ignoruje)

Při překryvu více platných promocí vyhrává nejnovější `starts_at`, při shodě
`created_at`, potom `id` (vše sestupně) — výběr je vždy deterministický.

Modul záměrně neimportuje esl_update_service (ten importuje jeho), aby nevznikl
cyklický import.
"""
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from sqlalchemy.orm import Session

from app.models.product import Product, Promotion


def get_active_promotion(
    db: Session, tenant_id: uuid.UUID, product: Product, now: datetime | None = None,
) -> Promotion | None:
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("get_active_promotion: `now` musí být timezone-aware")

    # Produkt jiného tenantu nikdy nedostane promoci v kontextu tohoto tenantu.
    product_tenant_id = getattr(product, "tenant_id", tenant_id)
    if product_tenant_id != tenant_id:
        return None

    try:
        base_price = Decimal(str(product.base_price))
    except (InvalidOperation, TypeError):
        return None
    if not base_price.is_finite() or base_price <= 0:
        return None

    return (
        db.query(Promotion)
        .filter(
            Promotion.tenant_id == tenant_id,
            Promotion.product_id == product.id,
            Promotion.is_active.is_(True),
            Promotion.starts_at <= now,
            Promotion.ends_at > now,
            Promotion.promo_price > 0,
            Promotion.promo_price < base_price,
        )
        .order_by(Promotion.starts_at.desc(), Promotion.created_at.desc(), Promotion.id.desc())
        .first()
    )
