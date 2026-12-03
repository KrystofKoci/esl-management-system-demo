"""
PROMO-3A5: Pydantic schemas pro Campaign CRUD/schedule/cancel/clone/preview API.

Peněžní pole (`promo_price`, `base_price`) používají `float` — stejná
konvence jako `app/schemas/product.py` (`ProductOut.base_price: float`),
i když DB sloupce jsou `Numeric` (viz `PromotionCampaignItem.promo_price`).
"""
import uuid
from datetime import datetime

from pydantic import BaseModel, Field, field_validator


class CampaignItemIn(BaseModel):
    product_id: uuid.UUID
    promo_price: float


class CampaignCreate(BaseModel):
    name: str
    starts_at: datetime
    ends_at: datetime
    background: str = "YELLOW"
    template_id: uuid.UUID | None = None
    display_options: dict = Field(default_factory=dict)
    stores: list[uuid.UUID] = Field(default_factory=list)
    items: list[CampaignItemIn] = Field(default_factory=list)

    @field_validator("starts_at", "ends_at")
    @classmethod
    def _reject_naive_datetime(cls, v: datetime) -> datetime:
        # PROMO-3A5 zadání bod 17: API očekává timezone-aware datetime,
        # interně UTC — naive datetime se NIKDY tiše nepřevádí (nejasné, čí
        # časové pásmo autor myslel), rovnou se odmítne.
        if v.tzinfo is None:
            raise ValueError("Datum musí být timezone-aware (obsahovat časové pásmo)")
        return v


class CampaignUpdate(BaseModel):
    name: str | None = None
    starts_at: datetime | None = None
    ends_at: datetime | None = None
    background: str | None = None
    template_id: uuid.UUID | None = None
    display_options: dict | None = None
    # Pokud přítomné, NAHRAZUJE celý seznam (ne add/remove verb) — klient si
    # add/remove spočítá sám nad aktuálním stavem z GET detail a pošle
    # výsledný seznam. Jednodušší a jednoznačná sémantika než parciální
    # add/remove operace nad kolekcí v rámci jednoho PATCH pole.
    stores: list[uuid.UUID] | None = None
    items: list[CampaignItemIn] | None = None
    # PROMO-3A5 zadání bod 18: volitelná optimistic-concurrency kontrola nad
    # existujícím (dosud nevyužitým) `PromotionCampaign.version` sloupcem.
    expected_version: int | None = None

    @field_validator("starts_at", "ends_at")
    @classmethod
    def _reject_naive_datetime(cls, v: datetime | None) -> datetime | None:
        if v is not None and v.tzinfo is None:
            raise ValueError("Datum musí být timezone-aware (obsahovat časové pásmo)")
        return v


class CampaignCloneRequest(BaseModel):
    name: str | None = None


class CampaignStoreOut(BaseModel):
    store_id: str
    name: str


class CampaignItemOut(BaseModel):
    product_id: str
    product_name: str
    promo_price: float


class CampaignOut(BaseModel):
    id: str
    name: str
    persisted_status: str
    derived_status: str
    starts_at: datetime
    ends_at: datetime
    background: str
    template_id: str | None
    template_name: str | None
    display_options: dict
    store_count: int
    item_count: int
    created_at: datetime
    created_by: str | None
    scheduled_at: datetime | None
    scheduled_by: str | None
    cancelled_at: datetime | None
    cancelled_by: str | None
    version: int


class CampaignDetailOut(CampaignOut):
    stores: list[CampaignStoreOut]
    items: list[CampaignItemOut]


class CampaignTemplateSelectionOut(BaseModel):
    mode: str  # "FIXED" | "AUTO"
    template_id: str | None
    template_name: str | None
    valid: bool


class CampaignSamplePriceOut(BaseModel):
    product_id: str
    product_name: str
    base_price: float
    promo_price: float
    discount_percent: float | None


class CampaignPreviewOut(BaseModel):
    campaign_id: str
    derived_status: str
    affected_stores_count: int
    affected_products_count: int
    affected_devices_count: int
    devices_supporting_background: int
    devices_needing_background_fallback: int
    validation_warnings: list[str]
    template_selected: CampaignTemplateSelectionOut
    sample_prices: list[CampaignSamplePriceOut]
