import httpx

from app.services.integration_security import IntegrationError, Resolver, quote_path_segment, safe_get_json
from app.services.providers.base import ProductProvider, ProviderProduct, ProviderStore, ProviderPromotion


class RESTProductProvider(ProductProvider):
    """
    Generický REST provider — konfigurovatelné endpointy, žádné napojení
    na konkrétní zákaznický systém natvrdo. Konkrétní `DemoRetailProductProvider`
    by tuto třídu později podědil/nahradil, jakmile bude znám skutečný Demo Retail API kontrakt.

    SEC-PROD-2: všechny requesty jdou přes `integration_security.safe_get_json` — jen https,
    DNS ověřené veřejné adresy s pinnutou IP (ochrana proti DNS rebindingu), bez redirectů,
    s timeoutem a limitem velikosti. Chyby jsou jen stabilní kódy (IntegrationError).
    `resolver`/`transport` jsou injektovatelné kvůli testům (žádná skutečná síť).
    """

    def __init__(
        self, base_url: str, api_key: str | None = None, *,
        resolver: Resolver | None = None, transport: httpx.BaseTransport | None = None,
    ):
        self.base_url = (base_url or "").rstrip("/")
        self.headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._resolver = resolver
        self._transport = transport

    def _get(self, path: str):
        return safe_get_json(self.base_url, path, headers=self.headers,
                             resolver=self._resolver, transport=self._transport)

    def _list(self, path: str) -> list[dict]:
        data = self._get(path)
        if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")
        return data

    def get_products(self) -> list[ProviderProduct]:
        try:
            return [ProviderProduct(**item) for item in self._list("/products")]
        except TypeError:
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")

    def get_product(self, external_id: str) -> ProviderProduct | None:
        data = self._get(f"/products/{quote_path_segment(external_id)}")
        if not data:
            return None
        if not isinstance(data, dict):
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")
        try:
            return ProviderProduct(**data)
        except TypeError:
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")

    def get_prices(self) -> list[ProviderProduct]:
        return self.get_products()

    def get_stores(self) -> list[ProviderStore]:
        try:
            return [ProviderStore(**item) for item in self._list("/stores")]
        except TypeError:
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")

    def get_promotions(self) -> list[ProviderPromotion]:
        try:
            return [ProviderPromotion(**item) for item in self._list("/promotions")]
        except TypeError:
            raise IntegrationError("INTEGRATION_INVALID_RESPONSE")

    def sync(self) -> dict:
        return {"provider": "rest"}
