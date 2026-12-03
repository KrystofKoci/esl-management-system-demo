"""
Regrese na potvrzený label-preview bug: template s `data_binding` hodnotami
"name"/"base_price" (literální atributy modelu Product) se renderovala jako
prázdný text, protože `_resolve_binding` rozpoznávalo jen "Product.name"/
"PRODUCT_NAME" a "Product.currentPrice"/"PRICE" (viz app/services/render_service.py).

Čistě unit-test rendereru — bez DB/FastAPI TestClient (na rozdíl od
test_rbac_permissions.py apod.): `_resolve_binding`/`render_template` používají
z `product`/`promotion` jen atributy, žádnou skutečnou SQLAlchemy instanci
nevyžadují — `SimpleNamespace` postačuje.

Spouštění: `docker compose exec backend python -m pytest tests/test_render_service_bindings.py -v`
"""
from types import SimpleNamespace

from app.services.render_service import _resolve_binding, render_template


def _product(name="Testovací mléko 1L", base_price=44.44, currency="CZK"):
    return SimpleNamespace(
        id="test-product-id", name=name, base_price=base_price, currency=currency,
        unit_price=None, unit_price_unit=None, image_url=None,
    )


def test_name_alias_returns_product_name():
    product = _product()
    assert _resolve_binding({"data_binding": "name"}, product, None) == product.name
    # musí se chovat identicky jako existující kanonické bindingy (beze změny)
    assert _resolve_binding({"data_binding": "name"}, product, None) == _resolve_binding(
        {"data_binding": "PRODUCT_NAME"}, product, None
    )


def test_base_price_alias_returns_formatted_price():
    product = _product()
    expected = f"{product.base_price:.2f} {product.currency}"
    assert _resolve_binding({"data_binding": "base_price"}, product, None) == expected
    # musí se chovat identicky jako existující kanonický binding "PRICE" (beze změny)
    assert _resolve_binding({"data_binding": "base_price"}, product, None) == _resolve_binding(
        {"data_binding": "PRICE"}, product, None
    )


def test_render_template_with_name_and_base_price_bindings_has_no_empty_text_elements():
    product = _product()
    template_version = SimpleNamespace(elements=[
        {"x": 10, "y": 10, "width": 276, "height": 35, "type": "text",
         "data_binding": "name", "static_text": "", "visibility_condition": ""},
        {"x": 10, "y": 55, "width": 276, "height": 55, "type": "text",
         "data_binding": "base_price", "static_text": "", "visibility_condition": ""},
    ])

    _, snapshot = render_template(template_version, product, None, width=296, height=128)

    texts = [e["text"] for e in snapshot["elements"]]
    assert len(texts) == 2
    assert all(t != "" for t in texts), f"Nalezen prázdný text element: {snapshot['elements']}"
    assert texts[0] == product.name
    assert texts[1] == f"{product.base_price:.2f} {product.currency}"
