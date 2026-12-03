import csv

from app.services.integration_security import IntegrationError, resolve_csv_path
from app.services.providers.base import ProductProvider, ProviderProduct, ProviderStore, ProviderPromotion


_TRUE, _FALSE = ("1", "true", "ano", "yes"), ("0", "false", "ne", "no")
_TEXT_COLUMNS = ("category", "package_unit", "country_of_origin", "quality_class", "variety")


def _compliance(row: dict) -> dict:
    """8A-2B-11B: volitelné sloupce products.csv pro zákonné náležitosti cenovky — category, package_quantity,
    package_unit (g, kg, ml, l, m, ks), price_per_unit, country_of_origin, quality_class, variety, perishable,
    reference_price_30d. Sloupec, který v souboru není, se nepřenáší; prázdná hodnota údaj maže."""
    data: dict = {}
    for name in _TEXT_COLUMNS:
        if name in row:
            data[name] = (row[name] or "").strip() or None
    if data.get("package_unit") not in (None, "g", "kg", "ml", "l", "m", "ks"):
        raise ValueError("package_unit")
    for name in ("package_quantity", "reference_price_30d"):
        if name in row:
            data[name] = float(row[name].replace(",", ".")) if (row[name] or "").strip() else None
    for name in ("price_per_unit", "perishable"):
        if name in row:
            value = (row[name] or "").strip().lower()
            if value and value not in _TRUE + _FALSE:
                raise ValueError(name)
            data[name] = (value in _TRUE) if value else (False if name == "price_per_unit" else None)
    return data


class CSVProductProvider(ProductProvider):
    """
    Import skutečných dat zákazníka z CSV (spec bod 9, 23). Očekávaný formát:
    products.csv: external_id,ean,sku,name,price,currency,unit_price,unit_price_unit
                  + volitelné sloupce zákonných náležitostí (viz _compliance)
    stores.csv:   external_id,name,address,city,postal_code

    SEC-PROD-2: `products_csv_path`/`stores_csv_path` z konfigurace integrace jsou jen NÁZVY
    souborů v importním adresáři tenantu <INTEGRATION_CSV_BASE_DIR>/<tenant_id>/ — nikdy
    libovolná cesta na serveru (viz integration_security.resolve_csv_path). Chyby obsahu se
    hlásí stabilním kódem CSV_INVALID_CONTENT (žádná hodnota z řádku ani cesta v chybě).
    """

    def __init__(self, tenant_id, products_csv_path: str, stores_csv_path: str | None = None):
        self.tenant_id = tenant_id
        self.products_csv_path = products_csv_path
        self.stores_csv_path = stores_csv_path

    def _rows(self, filename: str) -> list[dict]:
        path = resolve_csv_path(self.tenant_id, filename)
        try:
            with open(path, newline="", encoding="utf-8") as f:
                return list(csv.DictReader(f))
        except (UnicodeDecodeError, csv.Error, OSError):
            raise IntegrationError("CSV_INVALID_CONTENT")

    def get_products(self) -> list[ProviderProduct]:  # volitelné sloupce náležitostí: viz _compliance
        out = []
        try:
            for row in self._rows(self.products_csv_path):
                out.append(
                    ProviderProduct(
                        external_id=row["external_id"],
                        ean=row.get("ean") or None,
                        sku=row.get("sku") or None,
                        name=row["name"],
                        price=float(row["price"]),
                        currency=row.get("currency", "CZK"),
                        unit_price=float(row["unit_price"]) if row.get("unit_price") else None,
                        unit_price_unit=row.get("unit_price_unit") or None,
                        compliance=_compliance(row),
                    )
                )
        except (KeyError, ValueError, TypeError):
            raise IntegrationError("CSV_INVALID_CONTENT")
        return out

    def get_product(self, external_id: str) -> ProviderProduct | None:
        return next((p for p in self.get_products() if p.external_id == external_id), None)

    def get_prices(self) -> list[ProviderProduct]:
        return self.get_products()

    def get_stores(self) -> list[ProviderStore]:
        if not self.stores_csv_path:
            return []
        try:
            return [ProviderStore(**row) for row in self._rows(self.stores_csv_path)]
        except (KeyError, ValueError, TypeError):
            raise IntegrationError("CSV_INVALID_CONTENT")

    def get_promotions(self) -> list[ProviderPromotion]:
        return []

    def sync(self) -> dict:
        return {"provider": "csv", "products_file": self.products_csv_path}
