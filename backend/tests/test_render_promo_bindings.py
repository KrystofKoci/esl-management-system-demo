"""
Regresní testy pro bindingy základní a akční ESL šablony (render_service.py):
EAN, ORIGINAL_PRICE, DISCOUNT_PERCENT + podmínky viditelnosti ean.exists /
discount.exists, kreslení `size`/`alignment` a české znaky.

Čisté unit testy bez DB (SimpleNamespace, stejně jako test_render_service_bindings.py).
Layouty se berou ze seed.py (BASIC_/PROMO_TEMPLATE_ELEMENTS), tedy testuje se přesně
to, co dostane tenant.

Spouštění: `docker compose exec backend python -m pytest tests/test_render_promo_bindings.py -v`
"""
import io
from decimal import Decimal
from types import SimpleNamespace

import pytest
from PIL import Image

from app.seed import BASIC_TEMPLATE_ELEMENTS, PROMO_TEMPLATE_ELEMENTS
from app.services.render_service import _element_visible, _resolve_binding, render_template

W, H = 296, 128


def _product(**over):
    base = dict(
        id="p1", name="Chléb kváskový 500 g", base_price=Decimal("100.00"), currency="CZK",
        ean="8591234567890", unit_price=None, unit_price_unit=None, image_url=None,
    )
    base.update(over)
    return SimpleNamespace(**base)


def _promo(price):
    return SimpleNamespace(id="promo-1", promo_price=price, ends_at=None)


def _b(binding, product, promotion=None):
    return _resolve_binding({"data_binding": binding}, product, promotion)


# --- EAN ----------------------------------------------------------------------

def test_ean_binding_returns_product_ean():
    assert _b("EAN", _product(ean="8591234567890")) == "8591234567890"


@pytest.mark.parametrize("alias", ["Product.ean", "ean"])
def test_ean_binding_aliases_match_canonical(alias):
    p = _product()
    assert _b(alias, p) == _b("EAN", p) == p.ean


@pytest.mark.parametrize("ean", [None, "", "   "])
def test_ean_binding_missing_ean_is_empty_and_hides_ean_elements(ean):
    p = _product(ean=ean)
    assert _b("EAN", p) == ""
    assert _element_visible({"visibility_condition": "ean.exists"}, p, None) is False


def test_ean_exists_visible_when_ean_present():
    assert _element_visible({"visibility_condition": "ean.exists"}, _product(), None) is True


# --- DISCOUNT_PERCENT / ORIGINAL_PRICE ------------------------------------------

def test_discount_percent_and_original_price_for_regular_discount():
    p, promo = _product(base_price=Decimal("100.00")), _promo(Decimal("75.00"))
    assert _b("DISCOUNT_PERCENT", p, promo) == "-25 %"
    assert _b("ORIGINAL_PRICE", p, promo) == "100.00 CZK"


def test_discount_percent_accepts_float_prices():
    # unit testy/jiné cesty mohou dodat float místo Decimal z DB
    assert _b("DISCOUNT_PERCENT", _product(base_price=200.0), _promo(150.0)) == "-25 %"


def test_discount_percent_rounds_down_never_overstates_discount():
    # 3 -> 1 je 66,67 % -> zobrazí se 66 %, ne 67 %
    assert _b("DISCOUNT_PERCENT", _product(base_price=Decimal("3.00")), _promo(Decimal("1.00"))) == "-66 %"


def test_discount_below_one_percent_shows_no_percent():
    p, promo = _product(base_price=Decimal("1000.00")), _promo(Decimal("999.50"))
    assert _b("DISCOUNT_PERCENT", p, promo) == ""
    # cena je ale skutečně nižší, takže původní cena i AKCE-podmínka platí
    assert _b("ORIGINAL_PRICE", p, promo) == "1000.00 CZK"


def test_no_promotion_gives_no_discount_and_no_original_price():
    p = _product()
    assert _b("DISCOUNT_PERCENT", p, None) == ""
    assert _b("ORIGINAL_PRICE", p, None) == ""
    assert _element_visible({"visibility_condition": "discount.exists"}, p, None) is False


@pytest.mark.parametrize("base", [Decimal("0"), Decimal("0.00"), Decimal("-5.00"), None])
def test_zero_negative_or_missing_base_price_never_divides_or_shows_discount(base):
    p, promo = _product(base_price=base), _promo(Decimal("10.00"))
    assert _b("DISCOUNT_PERCENT", p, promo) == ""
    assert _b("ORIGINAL_PRICE", p, promo) == ""
    assert _element_visible({"visibility_condition": "discount.exists"}, p, promo) is False


@pytest.mark.parametrize("promo_price", [Decimal("100.00"), Decimal("120.00")])
def test_promo_price_not_lower_than_base_is_not_a_discount(promo_price):
    p, promo = _product(base_price=Decimal("100.00")), _promo(promo_price)
    assert _b("DISCOUNT_PERCENT", p, promo) == ""
    assert _b("ORIGINAL_PRICE", p, promo) == ""
    assert _element_visible({"visibility_condition": "discount.exists"}, p, promo) is False


def test_promotion_with_missing_promo_price_is_not_a_discount():
    p, promo = _product(), _promo(None)
    assert _b("DISCOUNT_PERCENT", p, promo) == ""
    assert _b("ORIGINAL_PRICE", p, promo) == ""


def test_discount_exists_visible_for_real_discount():
    assert _element_visible(
        {"visibility_condition": "discount.exists"}, _product(), _promo(Decimal("75.00"))
    ) is True


# --- existující bindingy se nerozbily ---------------------------------------------

def test_existing_bindings_unchanged():
    p = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")
    promo = _promo(Decimal("75.00"))

    assert _b("PRODUCT_NAME", p) == p.name
    assert _b("PRICE", p, None) == "100.00 CZK"
    assert _b("PRICE", p, promo) == "75.00 CZK"          # PRICE je promo-aware
    assert _b("base_price", p, promo) == "75.00 CZK"     # stávající alias PRICE (beze změny)
    assert _b("PROMOTION_PRICE", p, promo) == "75.00 CZK"
    assert _b("PROMOTION_PRICE", p, None) == ""
    assert _b("UNIT_PRICE", p) == "25.00 CZK/1 kg"
    assert _resolve_binding({"data_binding": "PRICE", "static_text": "AKCE"}, p, promo) == "AKCE"
    assert _element_visible({"visibility_condition": "promotion.exists"}, p, promo) is True
    assert _element_visible({"visibility_condition": "promotion.exists"}, p, None) is False
    assert _element_visible({"visibility_condition": "unit_price.exists"}, _product(), None) is False


# --- výchozí layouty ------------------------------------------------------------------

def _texts(elements, product, promotion):
    _, snapshot = render_template(SimpleNamespace(elements=elements), product, promotion, W, H)
    return [e["text"] for e in snapshot["elements"]]


def test_basic_template_shows_name_price_ean_and_no_promo_info():
    p = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")

    texts = _texts(BASIC_TEMPLATE_ELEMENTS, p, None)

    assert p.name in texts and "100.00 CZK" in texts and p.ean in texts
    assert not {"AKCE", "dříve"} & set(texts)
    assert not any("%" in t for t in texts)


def test_basic_template_with_active_promotion_shows_current_price_but_no_promo_info():
    # Základní šablona nikdy neukazuje AKCE/procento/původní cenu — jen aktuální cenu
    # (stejnou, jaká jde na displej jako desired_price).
    texts = _texts(BASIC_TEMPLATE_ELEMENTS, _product(), _promo(Decimal("75.00")))

    assert "75.00 CZK" in texts
    assert "100.00 CZK" not in texts
    assert not {"AKCE", "dříve"} & set(texts)
    assert not any("%" in t for t in texts)


def test_promo_template_with_promotion_shows_all_promo_information():
    p = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")

    texts = _texts(PROMO_TEMPLATE_ELEMENTS, p, _promo(Decimal("75.00")))

    assert p.name in texts
    assert "AKCE" in texts
    assert "dříve" in texts
    assert "100.00 CZK" in texts        # původní cena
    assert "-25 %" in texts             # sleva
    assert "75.00 CZK" in texts         # dominantní aktuální (promo) cena
    assert "25.00 CZK/1 kg" in texts    # jednotková cena
    assert p.ean in texts


def test_promo_template_without_promotion_degrades_to_clean_regular_price():
    texts = _texts(PROMO_TEMPLATE_ELEMENTS, _product(), None)

    assert "100.00 CZK" in texts        # velká cena = běžná cena (PRICE), nikdy prázdná
    assert not {"AKCE", "dříve"} & set(texts)
    assert not any("%" in t for t in texts)
    assert _product().ean in texts
    assert texts.count("100.00 CZK") == 1   # původní cena se nezobrazuje


def test_promo_template_with_non_discount_promotion_hides_discount_info_but_keeps_price():
    texts = _texts(PROMO_TEMPLATE_ELEMENTS, _product(), _promo(Decimal("120.00")))

    assert "120.00 CZK" in texts
    assert "dříve" not in texts and not any("%" in t for t in texts)
    assert "100.00 CZK" not in texts


@pytest.mark.parametrize("elements", [BASIC_TEMPLATE_ELEMENTS, PROMO_TEMPLATE_ELEMENTS])
def test_template_without_ean_hides_ean_label_and_value(elements):
    texts = _texts(elements, _product(ean=None), None)
    assert "EAN" not in texts


@pytest.mark.parametrize("elements", [BASIC_TEMPLATE_ELEMENTS, PROMO_TEMPLATE_ELEMENTS])
def test_default_layouts_fit_display_and_use_only_supported_bindings(elements):
    supported = {"PRODUCT_NAME", "PRICE", "UNIT_PRICE", "ORIGINAL_PRICE", "DISCOUNT_PERCENT", "EAN", None}
    for el in elements:
        assert el["x"] >= 0 and el["y"] >= 0, el
        assert el["x"] + el["width"] <= W and el["y"] + el["height"] <= H, el
        assert el["data_binding"] in supported, el


def test_default_layouts_have_no_overlapping_elements():
    for elements in (BASIC_TEMPLATE_ELEMENTS, PROMO_TEMPLATE_ELEMENTS):
        for i, a in enumerate(elements):
            for b in elements[i + 1:]:
                overlap_x = a["x"] < b["x"] + b["width"] and b["x"] < a["x"] + a["width"]
                overlap_y = a["y"] < b["y"] + b["height"] and b["y"] < a["y"] + a["height"]
                assert not (overlap_x and overlap_y), (a, b)


@pytest.mark.parametrize("elements", [BASIC_TEMPLATE_ELEMENTS, PROMO_TEMPLATE_ELEMENTS])
def test_price_is_the_largest_element(elements):
    price = next(e for e in elements if e["data_binding"] == "PRICE")
    assert price["size"] == max(e["size"] for e in elements)


# --- renderer: size / alignment / čeština ------------------------------------------------

def _render(elements, product=None, promotion=None):
    png, _ = render_template(SimpleNamespace(elements=elements), product or _product(), promotion, W, H)
    return Image.open(io.BytesIO(png)).convert("L")


def _ink_bbox(img):
    return img.point(lambda v: 255 if v < 128 else 0).getbbox()


def _el(**over):
    base = dict(type="TEXT", x=10, y=10, width=276, height=60, font="default", size=12, alignment="left",
                data_binding=None, visibility_condition=None, static_text="Ag 129")
    base.update(over)
    return base


def test_font_size_is_honoured():
    small = _ink_bbox(_render([_el(size=12)]))
    large = _ink_bbox(_render([_el(size=40)]))
    assert (large[3] - large[1]) > 2 * (small[3] - small[1])


def test_right_alignment_pushes_text_to_right_edge_of_box():
    left = _ink_bbox(_render([_el(alignment="left")]))
    right = _ink_bbox(_render([_el(alignment="right")]))
    assert right[0] > left[0] + 100
    assert right[2] <= 10 + 276


def test_overlong_text_is_shrunk_or_truncated_inside_its_box():
    el = _el(width=120, size=30, static_text="Velmi dlouhý název produktu který se nevejde " * 3)
    bbox = _ink_bbox(_render([el]))
    assert bbox[2] <= el["x"] + el["width"]


def test_czech_diacritics_are_rendered_not_tofu():
    def ink(text):
        return _render([_el(size=24, static_text=text)]).tobytes()

    tofu = ink("￿￿￿￿￿")          # znak, který font nemá
    assert ink("řčěšž") != tofu
    assert ink("řčěšž") != ink("rcesz")                   # háčky se skutečně vykreslují
    assert ink("éáí") != tofu
