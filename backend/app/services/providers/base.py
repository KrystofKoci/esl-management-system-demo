"""
Integrační vrstva na ERP/POS (spec bod 22). Žádné natvrdo zakódované
zákaznické DB připojení — pouze tento interface a jeho implementace.
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field


@dataclass
class ProviderProduct:
    external_id: str
    ean: str | None
    sku: str | None
    name: str
    price: float
    currency: str = "CZK"
    unit_price: float | None = None
    unit_price_unit: str | None = None
    custom_fields: dict = field(default_factory=dict)
    # 8A-2B-11B: volitelné údaje pro zákonné náležitosti cenovky. Jen klíče, které zdroj skutečně dodal:
    # category, package_quantity, package_unit, price_per_unit, country_of_origin, quality_class, variety, perishable,
    # listed_at, reference_price_30d (nejnižší cena za 30 dní podle ERP — použije se při zdroji referenční ceny ERP).
    compliance: dict = field(default_factory=dict)


@dataclass
class ProviderStore:
    external_id: str
    name: str
    address: str = ""
    city: str = ""
    postal_code: str = ""


@dataclass
class ProviderPromotion:
    product_external_id: str
    promo_price: float
    starts_at: str
    ends_at: str


class ProductProvider(ABC):
    """Implementují MockProductProvider, CSVProductProvider, RESTProductProvider, (později DemoRetailProductProvider)."""

    @abstractmethod
    def get_products(self) -> list[ProviderProduct]: ...

    @abstractmethod
    def get_product(self, external_id: str) -> ProviderProduct | None: ...

    @abstractmethod
    def get_prices(self) -> list[ProviderProduct]: ...

    @abstractmethod
    def get_stores(self) -> list[ProviderStore]: ...

    @abstractmethod
    def get_promotions(self) -> list[ProviderPromotion]: ...

    @abstractmethod
    def sync(self) -> dict:
        """Volitelný hook pro providery, které si sami udržují interní stav (např. REST paging)."""
        ...
