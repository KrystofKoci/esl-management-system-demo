import random

from app.services.providers.base import ProductProvider, ProviderProduct, ProviderStore, ProviderPromotion


class MockProductProvider(ProductProvider):
    """
    Generuje syntetická demo data pro vývoj (spec bod 41). NIKDY se nesnaží
    napodobovat skutečná data Demo Retail — jde čistě o demo produkty/prodejny.
    """

    DEMO_PRODUCTS = [
        ("Kola limonáda 1,5 l", "8595001234561", 39.90, 26.60, "1 l"),
        ("Chléb konzumní kmínový", "8595001234562", 34.90, 41.06, "1 kg"),
        ("Mléko polotučné 1 l", "8595001234563", 24.90, 24.90, "1 l"),
        ("Máslo 250 g", "8595001234564", 54.90, 219.60, "1 kg"),
        ("Vejce M 10 ks", "8595001234565", 69.90, None, None),
        ("Jablka Gala 1 kg", "8595001234566", 42.90, 42.90, "1 kg"),
        ("Rohlík", "8595001234567", 3.90, None, None),
        ("Sýr Eidam 30% 1 kg", "8595001234568", 159.90, 159.90, "1 kg"),
        ("Jogurt bílý 150 g", "8595001234569", 12.90, 86.00, "1 kg"),
        ("Těstoviny 500 g", "8595001234570", 29.90, 59.80, "1 kg"),
    ]

    def _all(self) -> list[ProviderProduct]:
        items = []
        for i in range(30):
            base = self.DEMO_PRODUCTS[i % len(self.DEMO_PRODUCTS)]
            name, ean_prefix, price, unit_price, unit_price_unit = base
            suffix = i // len(self.DEMO_PRODUCTS)
            items.append(
                ProviderProduct(
                    external_id=f"DEMO-{i+1:04d}",
                    ean=str(int(ean_prefix) + suffix),
                    sku=f"SKU-{i+1:04d}",
                    name=name if suffix == 0 else f"{name} ({suffix+1})",
                    price=price,
                    currency="CZK",
                    unit_price=unit_price,
                    unit_price_unit=unit_price_unit,
                )
            )
        return items

    def get_products(self) -> list[ProviderProduct]:
        return self._all()

    def get_product(self, external_id: str) -> ProviderProduct | None:
        return next((p for p in self._all() if p.external_id == external_id), None)

    def get_prices(self) -> list[ProviderProduct]:
        return self._all()

    def get_stores(self) -> list[ProviderStore]:
        return [
            ProviderStore(external_id="DEMO-KLADNO", name="Demo Retail Kladno", city="Kladno", address="Demo 1", postal_code="27201"),
            ProviderStore(external_id="DEMO-PRAHA", name="Demo Retail Praha", city="Praha", address="Demo 2", postal_code="10000"),
            ProviderStore(external_id="DEMO-BRNO", name="Demo Retail Brno", city="Brno", address="Demo 3", postal_code="60200"),
        ]

    def get_promotions(self) -> list[ProviderPromotion]:
        return []

    def sync(self) -> dict:
        return {"provider": "mock", "note": "syntetická demo data, žádná reálná ERP komunikace"}
