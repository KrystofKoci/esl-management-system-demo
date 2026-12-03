"""
PROMO-3A5: Campaign CRUD/schedule/cancel/clone/preview — doménová vrstva.

Framework-agnostic (žádný FastAPI/HTTPException import zde, stejný vzor jako
`pricing_service.py`/`promotion_service.py`) — router (`app/api/routes/
campaigns.py`) překládá `CampaignServiceError`/`CampaignScheduleValidationError`
na HTTP odpovědi.

Store-scope funkce (`can_view_campaign`/`can_mutate_campaign`/
`assert_store_ids_writable`) berou `allowed_store_ids: set[uuid.UUID] | None`
(None = tenant-wide) jako prostý parametr — router ho získá z existujícího
`app.core.deps.get_store_scope_ids`, aby tenhle modul nezávisel na
FastAPI/CurrentUser (žádná druhá store-scope politika, zadání bod 13).

NEIMPLEMENTUJE druhou pricing/template-selection logiku — `validate_campaign_
schedulable`/preview znovupoužívají `get_base_price` (pricing_service),
`resolve_applied_background`, `_resolve_campaign_template_version` a
`_select_canonical_promo_template_version` (esl_update_service), stejné
kanonické funkce, které při execution/reconciliation používá `process_job_item`/
`reconcile_campaign_render_state` (PROMO-3A3B/3A4).

Lifecycle integrace (zadání bod 20): tento modul NIKDY přímo nevytváří
ESLUpdateJob ani nevolá `process_update_job` — mutace commitne a canonical
`reconcile_campaign_render_state` (PROMO-3A4 beat, každou minutu) zajistí
konvergenci zařízení. Žádná druhá execution pipeline.
"""
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import and_, exists, false, func, or_, select
from sqlalchemy.orm import Session

from app.models.campaign import (
    CampaignBackground, CampaignSource, CampaignStatus,
    PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore,
)
from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, TemplateRole
from app.models.product import Product
from app.models.store import Store
from app.schemas.campaign import CampaignCreate, CampaignItemIn, CampaignUpdate
from app.services.esl_update_service import (
    _resolve_campaign_template_version, _select_canonical_promo_template_version, resolve_applied_background,
)
from app.services.pricing_service import InvalidBasePriceError, PricingTenantMismatchError, get_base_price

VALID_BACKGROUNDS = (CampaignBackground.WHITE.value, CampaignBackground.YELLOW.value, CampaignBackground.RED.value)


class CampaignServiceError(Exception):
    """Řízená doménová chyba — router ji převede na HTTPException(status_code, message)."""

    def __init__(self, message: str, *, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


class CampaignScheduleValidationError(CampaignServiceError):
    """Selhání `/schedule` (nebo PATCH nad SCHEDULED kampaní) — nese CELÝ seznam chyb, ne jen první."""

    def __init__(self, errors: list[str]):
        super().__init__("Kampaň nelze naplánovat: " + "; ".join(errors), status_code=422)
        self.errors = errors


# --- derived status / store-scope ---------------------------------------------------------------

def derived_campaign_status(campaign: PromotionCampaign, *, now: datetime) -> str:
    """
    Jediné místo, které z (persisted status, starts_at, ends_at, now) odvodí
    ACTIVE/ENDED — NIKDY se neukládá do DB (zadání bod 3).
    """
    if campaign.status == CampaignStatus.DRAFT.value:
        return "DRAFT"
    if campaign.status == CampaignStatus.CANCELLED.value:
        return "CANCELLED"
    # persisted SCHEDULED
    if now < campaign.starts_at:
        return "SCHEDULED"
    if now < campaign.ends_at:
        return "ACTIVE"
    return "ENDED"


def campaign_store_ids(campaign: PromotionCampaign) -> set[uuid.UUID]:
    return {cs.store_id for cs in campaign.stores}


def is_storeless_own_draft(campaign: PromotionCampaign, *, user_id: uuid.UUID | None) -> bool:
    """
    PROMO-3A5B: creator fallback — PLATÍ VÝHRADNĚ pro DRAFT kampaň BEZ ŽÁDNÉ
    store, kterou založil PRÁVĚ `user_id`. Jakmile má kampaň alespoň jednu
    store (přidanou kýmkoliv), NEBO přestane být DRAFT, tenhle fallback se
    už nikdy nepoužije — `can_view_campaign`/`can_mutate_campaign` spadnou
    zpátky na normální store-intersection/subset pravidla (zadání bod 3).
    Nikdy nedělá storeless draft tenant-wide viditelný pro jiné uživatele —
    porovnává se PŘESNĚ `created_by == user_id`, ne jen role/tenant.
    """
    if user_id is None:
        return False
    return campaign.status == CampaignStatus.DRAFT.value and not campaign.stores and campaign.created_by == user_id


def can_view_campaign(
    *, allowed_store_ids: set[uuid.UUID] | None, campaign_stores: set[uuid.UUID],
    is_own_storeless_draft: bool = False,
) -> bool:
    """
    Zadání bod 13: viditelná pro store-scoped roli jen pokud MÁ ALESPOŇ JEDNU
    store ve scope. PROMO-3A5B: pro STORELESS kampaň (`campaign_stores`
    prázdné) se navíc povolí VÝHRADNĚ jejímu tvůrci (`is_own_storeless_draft`)
    — oprava bugu "create -> creator si vlastní draft hned poté nezobrazí"
    (bez toho `not campaign_stores` vždy vrátilo False, i pro tvůrce).
    """
    if allowed_store_ids is None:  # SUPER_ADMIN/TENANT_ADMIN — tenant-wide
        return True
    if not campaign_stores:
        return is_own_storeless_draft
    return bool(campaign_stores & allowed_store_ids)


def can_mutate_campaign(
    *, allowed_store_ids: set[uuid.UUID] | None, campaign_stores: set[uuid.UUID],
    is_own_storeless_draft: bool = False,
) -> bool:
    """
    Zadání bod 13: mutace jen pokud VŠECHNY current stores kampaně leží ve
    scope. PROMO-3A5B: pro STORELESS kampaň se dřívější "prázdná množina je
    triviálně podmnožina čehokoliv" chovalo jako vždy True pro JAKÉHOKOLIV
    store-scoped uživatele (ne jen tvůrce) — teď stejně jako u
    `can_view_campaign` platí VÝHRADNĚ pro tvůrce. Jakmile má kampaň store,
    tahle vetev se už nepoužije (zadání bod 3 "creator status must NOT
    bypass mixed/out-of-scope store protections after stores exist").
    """
    if allowed_store_ids is None:
        return True
    if not campaign_stores:
        return is_own_storeless_draft
    return campaign_stores.issubset(allowed_store_ids)


def assert_store_ids_writable(*, allowed_store_ids: set[uuid.UUID] | None, store_ids: set[uuid.UUID]) -> None:
    """Zadání bod 13: "Při create/update nesmí přidat store mimo scope"."""
    if allowed_store_ids is None:
        return
    if not store_ids.issubset(allowed_store_ids):
        raise CampaignServiceError("Nemáte přístup k některé z vybraných prodejen.", status_code=403)


# --- tenant-safe reference resolution -------------------------------------------------------------

def resolve_stores_for_tenant(db: Session, tenant_id: uuid.UUID, store_ids: list[uuid.UUID]) -> list[Store]:
    unique_ids = list(dict.fromkeys(store_ids))
    if not unique_ids:
        return []
    rows = db.query(Store).filter(Store.tenant_id == tenant_id, Store.id.in_(unique_ids)).all()
    missing = set(unique_ids) - {s.id for s in rows}
    if missing:
        # Cizí/neexistující store_id se nesmí odlišit od "neexistuje" (zadání bod 14) —
        # stejná 404 zpráva pro oba případy.
        raise CampaignServiceError("Některá prodejna neexistuje nebo nepatří tenantovi.", status_code=404)
    return rows


def resolve_products_for_tenant(db: Session, tenant_id: uuid.UUID, product_ids: list[uuid.UUID]) -> dict[uuid.UUID, Product]:
    unique_ids = list(dict.fromkeys(product_ids))
    if not unique_ids:
        return {}
    rows = db.query(Product).filter(Product.tenant_id == tenant_id, Product.id.in_(unique_ids)).all()
    found = {p.id: p for p in rows}
    missing = set(unique_ids) - set(found.keys())
    if missing:
        raise CampaignServiceError("Některý produkt neexistuje nebo nepatří tenantovi.", status_code=404)
    return found


def resolve_template_reference(db: Session, tenant_id: uuid.UUID, template_id: uuid.UUID | None) -> None:
    """
    JEN existence + tenant-ownership (pro CREATE/PATCH) — NE plná
    active/role=PROMO/published validace, ta je výhradně schedule-time
    (`validate_campaign_schedulable`, zadání bod 4 "DRAFT může být ještě
    nekompletní").
    """
    if template_id is None:
        return
    template = db.query(ESLTemplate).filter(ESLTemplate.id == template_id, ESLTemplate.tenant_id == tenant_id).first()
    if template is None:
        raise CampaignServiceError("Šablona neexistuje nebo nepatří tenantovi.", status_code=404)


def assert_no_duplicate_products(items: list[CampaignItemIn]) -> None:
    seen: set[uuid.UUID] = set()
    for item in items:
        if item.product_id in seen:
            raise CampaignServiceError(f"Produkt {item.product_id} je v seznamu položek vícekrát.", status_code=422)
        seen.add(item.product_id)


def assert_positive_promo_prices(items: list[CampaignItemIn]) -> None:
    for item in items:
        if item.promo_price is None or item.promo_price <= 0:
            raise CampaignServiceError(f"Akční cena produktu {item.product_id} musí být kladná.", status_code=422)


# --- CRUD -------------------------------------------------------------------------------------

def create_campaign(
    db: Session, *, tenant_id: uuid.UUID, user_id: uuid.UUID,
    allowed_store_ids: set[uuid.UUID] | None, payload: CampaignCreate,
) -> PromotionCampaign:
    if not payload.name or not payload.name.strip():
        raise CampaignServiceError("Název kampaně je povinný.", status_code=422)
    if payload.starts_at >= payload.ends_at:
        raise CampaignServiceError("Datum konce musí být po datu začátku.", status_code=422)
    if payload.background not in VALID_BACKGROUNDS:
        raise CampaignServiceError("Neplatné pozadí (očekáváno WHITE/YELLOW/RED).", status_code=422)

    store_ids = set(payload.stores)
    assert_store_ids_writable(allowed_store_ids=allowed_store_ids, store_ids=store_ids)
    resolve_stores_for_tenant(db, tenant_id, payload.stores)

    assert_no_duplicate_products(payload.items)
    assert_positive_promo_prices(payload.items)
    resolve_products_for_tenant(db, tenant_id, [i.product_id for i in payload.items])

    resolve_template_reference(db, tenant_id, payload.template_id)

    campaign = PromotionCampaign(
        tenant_id=tenant_id, name=payload.name.strip(), status=CampaignStatus.DRAFT.value,
        starts_at=payload.starts_at, ends_at=payload.ends_at, background=payload.background,
        template_id=payload.template_id, display_options=payload.display_options or {},
        source=CampaignSource.MANUAL.value, created_by=user_id,
    )
    db.add(campaign)
    db.flush()

    for store_id in dict.fromkeys(payload.stores):
        db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant_id, store_id=store_id))
    for item in payload.items:
        db.add(PromotionCampaignItem(
            campaign_id=campaign.id, tenant_id=tenant_id, product_id=item.product_id, promo_price=item.promo_price,
        ))

    db.commit()
    db.refresh(campaign)
    return campaign


def apply_campaign_update(
    db: Session, *, campaign: PromotionCampaign, tenant_id: uuid.UUID,
    allowed_store_ids: set[uuid.UUID] | None, payload: CampaignUpdate,
) -> PromotionCampaign:
    # PROMO-3A6B-FIX: authoritative hranice je "po úspěšném /schedule už
    # Campaign není editovatelná" — kontroluje se VÝHRADNĚ persisted status
    # (`campaign.status`), NIKDY derived (zadání bod 2 "Nepoužívej pouze
    # derived status jako jedinou podmínku"). Dřív byl PATCH povolen i pro
    # SCHEDULED (s post-validací přes `validate_campaign_schedulable`), což
    # umožňovalo tiše měnit už naplánovanou/aktivní kampaň (manuální
    # acceptance nález). Raisuje se PŘED jakoukoliv mutací `campaign` —
    # žádná změna dat, žádný version increment, žádný vedlejší efekt.
    if campaign.status != CampaignStatus.DRAFT.value:
        raise CampaignServiceError(
            "Upravit lze pouze koncept (DRAFT) kampaně. Naplánovanou, aktivní, ukončenou nebo "
            "zrušenou kampaň nelze editovat — vytvořte klon (Klonovat) a upravte ten.",
            status_code=409,
        )

    if payload.expected_version is not None and payload.expected_version != campaign.version:
        raise CampaignServiceError(
            "Kampaň byla mezitím změněna jiným uživatelem. Načtěte aktuální verzi a zkuste to znovu.",
            status_code=409,
        )

    provided = payload.model_fields_set

    if "name" in provided:
        if not payload.name or not payload.name.strip():
            raise CampaignServiceError("Název kampaně je povinný.", status_code=422)
        campaign.name = payload.name.strip()

    new_starts_at = payload.starts_at if "starts_at" in provided else campaign.starts_at
    new_ends_at = payload.ends_at if "ends_at" in provided else campaign.ends_at
    if ("starts_at" in provided or "ends_at" in provided) and new_starts_at >= new_ends_at:
        raise CampaignServiceError("Datum konce musí být po datu začátku.", status_code=422)
    if "starts_at" in provided:
        campaign.starts_at = payload.starts_at
    if "ends_at" in provided:
        campaign.ends_at = payload.ends_at

    if "background" in provided:
        if payload.background not in VALID_BACKGROUNDS:
            raise CampaignServiceError("Neplatné pozadí (očekáváno WHITE/YELLOW/RED).", status_code=422)
        campaign.background = payload.background

    if "template_id" in provided:
        resolve_template_reference(db, tenant_id, payload.template_id)
        campaign.template_id = payload.template_id

    if "display_options" in provided:
        campaign.display_options = payload.display_options or {}

    if "stores" in provided:
        new_store_ids = set(payload.stores or [])
        assert_store_ids_writable(allowed_store_ids=allowed_store_ids, store_ids=new_store_ids)
        resolve_stores_for_tenant(db, tenant_id, payload.stores or [])
        db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).delete()
        for store_id in dict.fromkeys(payload.stores or []):
            db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant_id, store_id=store_id))

    if "items" in provided:
        new_items = payload.items or []
        assert_no_duplicate_products(new_items)
        assert_positive_promo_prices(new_items)
        resolve_products_for_tenant(db, tenant_id, [i.product_id for i in new_items])
        db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).delete()
        for item in new_items:
            db.add(PromotionCampaignItem(
                campaign_id=campaign.id, tenant_id=tenant_id, product_id=item.product_id, promo_price=item.promo_price,
            ))

    campaign.version += 1

    # PROMO-3A6B-FIX: post-edit re-validace přes `validate_campaign_schedulable`
    # zde už NENÍ potřeba — díky kontrole na začátku funkce je `campaign.status`
    # v tomto bodě VŽDY DRAFT, nikdy SCHEDULED (dřívější "changes to ACTIVE
    # campaign must be safe" větev se stala nedosažitelnou a byla odstraněna).
    db.commit()
    db.refresh(campaign)
    return campaign


def validate_campaign_schedulable(db: Session, campaign: PromotionCampaign, tenant_id: uuid.UUID) -> list[str]:
    """
    Zadání bod 7 (SCHEDULE) validation checklist. Vrací seznam chyb (prázdný
    == validní) — NIKDY nic sama nemění/nezapisuje.
    """
    errors: list[str] = []
    now = datetime.now(timezone.utc)

    if not campaign.name or not campaign.name.strip():
        errors.append("Název kampaně je povinný.")
    if campaign.starts_at is None or campaign.ends_at is None:
        errors.append("Datum začátku a konce je povinné.")
    else:
        if campaign.starts_at >= campaign.ends_at:
            errors.append("Datum konce musí být po datu začátku.")
        if campaign.ends_at <= now:
            errors.append("Datum konce musí být v budoucnosti.")
    if campaign.background not in VALID_BACKGROUNDS:
        errors.append("Neplatné pozadí (očekáváno WHITE/YELLOW/RED).")

    store_rows = db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).all()
    if not store_rows:
        errors.append("Kampaň musí mít alespoň jednu prodejnu.")

    item_rows = db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).all()
    if not item_rows:
        errors.append("Kampaň musí mít alespoň jeden produkt.")
    else:
        for item in item_rows:
            product = db.get(Product, item.product_id)
            if product is None or product.tenant_id != tenant_id:
                errors.append(f"Produkt {item.product_id} nepatří tenantovi.")
                continue
            promo_price = Decimal(str(item.promo_price))
            if promo_price <= 0:
                errors.append(f"Akční cena produktu {product.name} musí být kladná.")
                continue
            try:
                # Canonical base-price helper (zadání bod 16) — žádná druhá
                # implementace Decimal konverze/validace base_price.
                base_price = get_base_price(db, tenant_id, None, product)
            except (InvalidBasePriceError, PricingTenantMismatchError) as exc:
                errors.append(f"Produkt {product.name}: {exc}")
                continue
            if promo_price >= base_price:
                errors.append(f"Akční cena produktu {product.name} musí být nižší než základní cena ({base_price}).")

    if campaign.template_id is not None:
        # Stejná validace jako execution-time AUTO/FIXED rozhodnutí
        # (`_resolve_campaign_template_version`, esl_update_service.py) —
        # žádná druhá implementace.
        if _resolve_campaign_template_version(db, tenant_id, campaign.template_id) is None:
            errors.append(
                "Přiřazená šablona neexistuje, není aktivní, nepatří tenantovi nebo nemá roli PROMO s publikovanou verzí."
            )

    return errors


def schedule_campaign(db: Session, *, campaign: PromotionCampaign, tenant_id: uuid.UUID, user_id: uuid.UUID) -> PromotionCampaign:
    if campaign.status != CampaignStatus.DRAFT.value:
        raise CampaignServiceError("Naplánovat lze pouze koncept (DRAFT) kampaně.", status_code=409)

    errors = validate_campaign_schedulable(db, campaign, tenant_id)
    if errors:
        raise CampaignScheduleValidationError(errors)

    now = datetime.now(timezone.utc)
    campaign.status = CampaignStatus.SCHEDULED.value
    campaign.scheduled_at = now
    campaign.scheduled_by = user_id
    campaign.version += 1
    db.commit()
    db.refresh(campaign)
    return campaign


def cancel_campaign(db: Session, *, campaign: PromotionCampaign, user_id: uuid.UUID) -> tuple[PromotionCampaign, bool]:
    """Vrací (campaign, changed). changed=False pro idempotentní already-cancelled no-op (zadání bod 8)."""
    now = datetime.now(timezone.utc)
    if campaign.status == CampaignStatus.CANCELLED.value:
        return campaign, False
    if campaign.status == CampaignStatus.DRAFT.value:
        raise CampaignServiceError("Koncept (DRAFT) kampaně nelze zrušit — použijte smazání (DELETE).", status_code=409)
    if derived_campaign_status(campaign, now=now) == "ENDED":
        raise CampaignServiceError("Ukončenou kampaň nelze zrušit.", status_code=409)

    campaign.status = CampaignStatus.CANCELLED.value
    campaign.cancelled_at = now
    campaign.cancelled_by = user_id
    campaign.version += 1
    db.commit()
    db.refresh(campaign)
    return campaign, True


def delete_campaign(db: Session, *, campaign: PromotionCampaign) -> None:
    if campaign.status != CampaignStatus.DRAFT.value:
        raise CampaignServiceError("Smazat lze pouze koncept (DRAFT) kampaně — historie se nemaže.", status_code=409)
    db.delete(campaign)
    db.commit()


def clone_campaign(
    db: Session, *, campaign: PromotionCampaign, tenant_id: uuid.UUID, user_id: uuid.UUID,
    allowed_store_ids: set[uuid.UUID] | None, new_name: str | None,
) -> PromotionCampaign:
    source_stores = campaign_store_ids(campaign)
    # Klon dědí STEJNÉ prodejny jako zdroj -> manager smí klonovat jen
    # kampaň, kterou by směl i mutovat (zadání bod 13 "Kladno + Brno" pravidlo
    # by jinak šlo obejít klonováním). PROMO-3A5B: storeless DRAFT smí
    # klonovat jen jeho tvůrce (zadání bod 4 "CLONE: allowed if normal write
    # permission exists" — pro storeless to zůstává navíc podmíněno creator
    # fallbackem, stejně jako GET/PATCH).
    if not can_mutate_campaign(
        allowed_store_ids=allowed_store_ids, campaign_stores=source_stores,
        is_own_storeless_draft=is_storeless_own_draft(campaign, user_id=user_id),
    ):
        raise CampaignServiceError("Nemáte přístup ke všem prodejnám této kampaně.", status_code=403)

    clone = PromotionCampaign(
        tenant_id=tenant_id, name=(new_name or f"{campaign.name} (kopie)").strip(),
        status=CampaignStatus.DRAFT.value,
        # Časy zkopírované ze zdroje (starts_at/ends_at jsou NOT NULL v DB —
        # NULL zde není možné bez schema změny) — DRAFT stav vynucuje, že je
        # uživatel musí před /schedule znovu zkontrolovat (zadání bod 10).
        starts_at=campaign.starts_at, ends_at=campaign.ends_at,
        background=campaign.background, template_id=campaign.template_id,
        display_options=dict(campaign.display_options or {}),
        source=CampaignSource.MANUAL.value, created_by=user_id,
        # status/scheduled_*/cancelled_* se NEKOPÍRUJÍ (výchozí DRAFT/NULL) — zadání bod 10.
    )
    db.add(clone)
    db.flush()

    for cs in campaign.stores:
        db.add(PromotionCampaignStore(campaign_id=clone.id, tenant_id=tenant_id, store_id=cs.store_id))
    for item in campaign.items:
        db.add(PromotionCampaignItem(
            campaign_id=clone.id, tenant_id=tenant_id, product_id=item.product_id, promo_price=item.promo_price,
        ))

    db.commit()
    db.refresh(clone)
    return clone


# --- serializace -------------------------------------------------------------------------------

def _template_name(db: Session, template_id: uuid.UUID | None) -> str | None:
    if template_id is None:
        return None
    t = db.get(ESLTemplate, template_id)
    return t.name if t is not None else None


def serialize_campaign(db: Session, campaign: PromotionCampaign, *, now: datetime | None = None) -> dict:
    return _campaign_summary(
        campaign, now=now or datetime.now(timezone.utc),
        template_name=_template_name(db, campaign.template_id),
        store_count=db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).count(),
        item_count=db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).count(),
    )


# --- list (PERF-2D) ----------------------------------------------------------------------------

def derived_status_clause(status: str, *, now: datetime):
    """
    SQL ekvivalent `derived_campaign_status` (stejné hranice: `now < starts_at` = SCHEDULED,
    `now < ends_at` = ACTIVE, jinak ENDED). Neznámá hodnota = nic (stejně jako dřívější Python filtr).
    """
    c = PromotionCampaign
    scheduled = c.status == CampaignStatus.SCHEDULED.value
    clauses = {
        "DRAFT": c.status == CampaignStatus.DRAFT.value,
        "CANCELLED": c.status == CampaignStatus.CANCELLED.value,
        "SCHEDULED": and_(scheduled, c.starts_at > now),
        "ACTIVE": and_(scheduled, c.starts_at <= now, c.ends_at > now),
        "ENDED": and_(scheduled, c.starts_at <= now, c.ends_at <= now),
    }
    return clauses.get(status.upper(), false())


def visible_campaigns_clause(*, allowed_store_ids: set[uuid.UUID] | None, user_id: uuid.UUID | None):
    """
    SQL ekvivalent `can_view_campaign` + `is_storeless_own_draft` (PROMO-3A5B) pro seznam:
    tenant-wide role = None (bez filtru); store-scoped = alespoň jedna store kampaně ve scope,
    NEBO storeless DRAFT, který založil PRÁVĚ tento uživatel. Cizí storeless draft ani storeless
    ne-draft store-scoped uživatel nevidí (fail closed i pro prázdný scope).
    """
    if allowed_store_ids is None:
        return None
    link = PromotionCampaignStore
    in_scope = (
        exists().where(link.campaign_id == PromotionCampaign.id, link.store_id.in_(allowed_store_ids))
        if allowed_store_ids else false()
    )
    if user_id is None:
        return in_scope
    own_storeless_draft = and_(
        PromotionCampaign.status == CampaignStatus.DRAFT.value,
        PromotionCampaign.created_by == user_id,
        ~exists().where(link.campaign_id == PromotionCampaign.id),
    )
    return or_(in_scope, own_storeless_draft)


def list_campaign_summaries(
    db: Session, *, tenant_id: uuid.UUID, allowed_store_ids: set[uuid.UUID] | None, user_id: uuid.UUID | None,
    status: str | None, store_id: uuid.UUID | None, q: str | None, active_now: bool | None,
    limit: int, offset: int, now: datetime,
) -> list[dict]:
    """
    PERF-2D: seznam kampaní s filtrem scope/stavu/prodejny/názvu, řazením a stránkováním v SQL
    (dřív se načetly VŠECHNY kampaně tenantu, scope/stav se filtroval v Pythonu a každá kampaň
    přidala lazy-load stores + 3 dotazy serializace). Počty prodejen/položek a název šablony jsou
    korelované subdotazy téhož SELECTu — počet SQL příkazů nezávisí na velikosti stránky a odpověď
    nese jen počty (plné relace jsou v detailu GET /{id}).
    """
    store_count = (
        select(func.count()).select_from(PromotionCampaignStore)
        .where(PromotionCampaignStore.campaign_id == PromotionCampaign.id).correlate(PromotionCampaign)
        .scalar_subquery()
    )
    item_count = (
        select(func.count()).select_from(PromotionCampaignItem)
        .where(PromotionCampaignItem.campaign_id == PromotionCampaign.id).correlate(PromotionCampaign)
        .scalar_subquery()
    )
    template_name = (
        select(ESLTemplate.name).where(ESLTemplate.id == PromotionCampaign.template_id)
        .correlate(PromotionCampaign).scalar_subquery()
    )
    query = db.query(PromotionCampaign, store_count, item_count, template_name).filter(
        PromotionCampaign.tenant_id == tenant_id,
    )
    visible = visible_campaigns_clause(allowed_store_ids=allowed_store_ids, user_id=user_id)
    if visible is not None:
        query = query.filter(visible)
    if q:
        like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        query = query.filter(PromotionCampaign.name.ilike(like, escape="\\"))
    if store_id is not None:
        query = query.filter(exists().where(
            PromotionCampaignStore.campaign_id == PromotionCampaign.id, PromotionCampaignStore.store_id == store_id,
        ))
    if status:
        query = query.filter(derived_status_clause(status, now=now))
    if active_now:
        query = query.filter(derived_status_clause("ACTIVE", now=now))
    rows = (
        query.order_by(PromotionCampaign.created_at.desc(), PromotionCampaign.id.desc())
        .offset(offset).limit(limit).all()
    )
    return [
        _campaign_summary(c, now=now, store_count=stores, item_count=items, template_name=tname)
        for c, stores, items, tname in rows
    ]


def _campaign_summary(
    campaign: PromotionCampaign, *, now: datetime, template_name: str | None, store_count: int, item_count: int,
) -> dict:
    return {
        "id": str(campaign.id),
        "name": campaign.name,
        "persisted_status": campaign.status,
        "derived_status": derived_campaign_status(campaign, now=now),
        "starts_at": campaign.starts_at,
        "ends_at": campaign.ends_at,
        "background": campaign.background,
        "template_id": str(campaign.template_id) if campaign.template_id else None,
        "template_name": template_name,
        "display_options": campaign.display_options or {},
        "store_count": store_count,
        "item_count": item_count,
        "created_at": campaign.created_at,
        "created_by": str(campaign.created_by) if campaign.created_by else None,
        "scheduled_at": campaign.scheduled_at,
        "scheduled_by": str(campaign.scheduled_by) if campaign.scheduled_by else None,
        "cancelled_at": campaign.cancelled_at,
        "cancelled_by": str(campaign.cancelled_by) if campaign.cancelled_by else None,
        "version": campaign.version,
    }


def serialize_campaign_detail(db: Session, campaign: PromotionCampaign, *, now: datetime | None = None) -> dict:
    base = serialize_campaign(db, campaign, now=now)
    stores = (
        db.query(PromotionCampaignStore, Store)
        .join(Store, Store.id == PromotionCampaignStore.store_id)
        .filter(PromotionCampaignStore.campaign_id == campaign.id)
        .all()
    )
    items = (
        db.query(PromotionCampaignItem, Product)
        .join(Product, Product.id == PromotionCampaignItem.product_id)
        .filter(PromotionCampaignItem.campaign_id == campaign.id)
        .all()
    )
    base["stores"] = [{"store_id": str(cs.store_id), "name": s.name} for cs, s in stores]
    base["items"] = [{"product_id": str(it.product_id), "product_name": p.name, "promo_price": float(it.promo_price)} for it, p in items]
    return base


# --- preview ------------------------------------------------------------------------------------

def build_preview(db: Session, *, campaign: PromotionCampaign, tenant_id: uuid.UUID, now: datetime | None = None) -> dict:
    """
    Zadání bod 15: ŽÁDNÝ zápis do devices, žádný job, žádné adapter volání —
    jen čtení + čisté funkce (`resolve_applied_background`) a kanonické
    read-only template resolvery. Nikdy nevytváří ESLUpdateJob.
    """
    now = now or datetime.now(timezone.utc)
    validation_warnings = validate_campaign_schedulable(db, campaign, tenant_id)

    store_ids = [cs.store_id for cs in campaign.stores]
    product_ids = [it.product_id for it in campaign.items]

    affected_devices_count = 0
    devices_supporting = 0
    devices_fallback = 0
    if store_ids and product_ids:
        devices = (
            db.query(ESLDevice)
            .filter(
                ESLDevice.tenant_id == tenant_id,
                ESLDevice.store_id.in_(store_ids),
                ESLDevice.assigned_product_id.in_(product_ids),
            )
            .all()
        )
        affected_devices_count = len(devices)
        for device in devices:
            applied = resolve_applied_background(device.display_colors, campaign.background)
            if applied == campaign.background:
                devices_supporting += 1
            else:
                devices_fallback += 1

    if campaign.template_id is not None:
        valid_version = _resolve_campaign_template_version(db, tenant_id, campaign.template_id)
        template = db.get(ESLTemplate, campaign.template_id)
        template_selected = {
            "mode": "FIXED", "template_id": str(campaign.template_id),
            "template_name": template.name if template else None, "valid": valid_version is not None,
        }
    else:
        canonical_version = _select_canonical_promo_template_version(db, tenant_id)
        canonical_template = db.get(ESLTemplate, canonical_version.template_id) if canonical_version else None
        template_selected = {
            "mode": "AUTO", "template_id": str(canonical_template.id) if canonical_template else None,
            "template_name": canonical_template.name if canonical_template else None,
            "valid": canonical_version is not None,
        }

    sample_prices = []
    for item in campaign.items:
        product = db.get(Product, item.product_id)
        if product is None:
            continue
        try:
            base_price = get_base_price(db, tenant_id, None, product)
        except (InvalidBasePriceError, PricingTenantMismatchError):
            base_price = None
        promo_price = Decimal(str(item.promo_price))
        discount = None
        if base_price is not None and base_price > 0:
            discount = float((base_price - promo_price) / base_price * 100)
        sample_prices.append({
            "product_id": str(product.id), "product_name": product.name,
            "base_price": float(base_price) if base_price is not None else float(product.base_price),
            "promo_price": float(promo_price), "discount_percent": discount,
        })

    return {
        "campaign_id": str(campaign.id),
        "derived_status": derived_campaign_status(campaign, now=now),
        "affected_stores_count": len(store_ids),
        "affected_products_count": len(product_ids),
        "affected_devices_count": affected_devices_count,
        "devices_supporting_background": devices_supporting,
        "devices_needing_background_fallback": devices_fallback,
        "validation_warnings": validation_warnings,
        "template_selected": template_selected,
        "sample_prices": sample_prices,
    }
