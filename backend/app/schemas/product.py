from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

# SEC-PROD-4: ceny konečné, nezáporné (0 = současná business invarianta pro nový produkt bez ceny),
# s horní mezí (DB Numeric(12,2) + rozumný strop). NaN/Infinity pydantic odmítne (allow_inf_nan=False).
MAX_PRICE = 1_000_000
CURRENCY_PATTERN = r"^[A-Z]{3}$"


PackageUnit = Literal["g", "kg", "ml", "l", "m", "ks"]


class ProductComplianceFields(BaseModel):
    """8A-2B-11B: údaje pro zákonné náležitosti cenovky (vše volitelné; pravidla: app/services/price_compliance.py)."""
    category: str | None = Field(default=None, max_length=100)
    package_quantity: float | None = Field(default=None, gt=0, le=1_000_000, allow_inf_nan=False)
    package_unit: PackageUnit | None = None
    price_per_unit: bool | None = None             # vážené zboží: cena je za 1 package_unit
    country_of_origin: str | None = Field(default=None, max_length=100)
    quality_class: str | None = Field(default=None, max_length=50)
    variety: str | None = Field(default=None, max_length=100)
    perishable: bool | None = None
    listed_at: datetime | None = None


COMPLIANCE_FIELDS = tuple(ProductComplianceFields.model_fields)


class ProductCreate(ProductComplianceFields):
    external_erp_id: str | None = None
    ean: str | None = None
    sku: str | None = None
    name: str
    short_name: str = ""
    description: str = ""
    unit: str = "ks"
    base_price: float = Field(default=0, ge=0, le=MAX_PRICE, allow_inf_nan=False)
    currency: str = Field(default="CZK", pattern=CURRENCY_PATTERN)
    unit_price: float | None = Field(default=None, ge=0, le=MAX_PRICE, allow_inf_nan=False)
    unit_price_unit: str | None = None
    image_url: str | None = None
    barcode: str | None = None
    qr_data: str | None = None
    custom_fields: dict = Field(default_factory=dict)


class ProductUpdate(ProductComplianceFields):
    name: str | None = None
    short_name: str | None = None
    description: str | None = None
    image_url: str | None = None
    custom_fields: dict | None = None


class ProductOut(BaseModel):
    id: str
    ean: str | None
    sku: str | None
    name: str
    base_price: float
    currency: str
    unit_price: float | None
    unit_price_unit: str | None
    category: str | None = None
    package_quantity: float | None = None
    package_unit: str | None = None
    price_per_unit: bool = False
    country_of_origin: str | None = None
    quality_class: str | None = None
    variety: str | None = None
    perishable: bool | None = None
    listed_at: datetime | None = None

    class Config:
        from_attributes = True


class PriceChangeRequest(BaseModel):
    """
    SEC-PROD-4: ruční změna ceny přes API má VŽDY source=MANUAL — klient ji nemůže vydávat
    za ERP/IMPORT/PROMOTION (případné pole `source` v requestu se ignoruje).
    """
    new_price: float = Field(ge=0, le=MAX_PRICE, allow_inf_nan=False)
    currency: str = Field(default="CZK", pattern=CURRENCY_PATTERN)
    effective_from: datetime | None = None  # None = ihned
    effective_to: datetime | None = None


class PriceHistoryOut(BaseModel):
    id: str
    old_price: float | None
    new_price: float
    currency: str
    effective_from: datetime
    effective_to: datetime | None
    source: str
    changed_at: datetime
    is_applied: bool

    class Config:
        from_attributes = True
