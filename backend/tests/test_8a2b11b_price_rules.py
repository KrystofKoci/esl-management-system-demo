"""
8A-2B-11B — pravidla zákonných náležitostí cenovky (čisté funkce pricing vrstvy, bez databáze).
REFERENČNÍ CENA (obecné pravidlo, hranice okna, zboží < 30 dní, postupné slevy a přerušení, rychle se kazící, zdroj ERP,
nedoložitelné případy, zaokrouhlení procenta dolů, kontrolní příklad 1190 / 16 %) · JEDNOTKOVÁ CENA · OVOCE A ZELENINA ·
KONFIGURACE
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11b_price_rules.py -v`
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.services import price_compliance as pc
from app.services.price_compliance import PriceHistory, PricePoint

TZ = pc.zone("Europe/Prague")
NOW = datetime(2026, 10, 12, 10, 0, tzinfo=timezone.utc)
D = Decimal


def _history(*points, started=None) -> PriceHistory:
    """[(dní před NOW, cena, akce?)] -> historie; `started` = dní před NOW, kdy historie dvojice začíná."""
    rows = tuple(PricePoint(NOW - timedelta(days=days), D(price), promo) for days, price, promo in points)
    start = NOW - timedelta(days=started) if started is not None else (rows[0].valid_from if rows else None)
    return PriceHistory(rows, start)


def _reference(history, price, *, start=NOW, listed=None, now=NOW):
    return pc.reference_from_history(history, price=D(price), discount_start=start, now=now, tz=TZ, listed_at=listed)


def _rules(**config) -> pc.TenantRules:
    return pc.parse_rules(enabled=True, reference_source=config.pop("source", "PLATFORM"), timezone_name=None,
                          config=config, default_timezone="Europe/Prague")


def _product(**fields) -> SimpleNamespace:
    base = dict(category=None, package_quantity=None, package_unit=None, price_per_unit=False, country_of_origin=None,
                quality_class=None, variety=None, perishable=None, listed_at=None, erp_reference_price_30d=None)
    return SimpleNamespace(**{**base, **fields})


def _pricing(base, effective=None, *, starts_at=None) -> SimpleNamespace:
    promo = effective is not None
    base_d, eff_d = D(base), D(effective or base)
    return SimpleNamespace(base_price=base_d, effective_price=eff_d, promo_active=promo, starts_at=starts_at,
                           discount_percent=int((base_d - eff_d) / base_d * 100) if promo else 0)


# ============================================================================================ REFERENČNÍ CENA

def test_golden_example_reference_1190_and_discount_16_percent():
    """Kontrolní příklad ze zadání: ceny za 30 dní 1590 / 1470 / 1190 / 1990, akční cena 990 -> 1190, 16 %."""
    result = _reference(_history((45, "1590", False), (28, "1470", False), (20, "1190", False), (5, "1990", False)), "990")
    assert (result.state, result.reference_price, result.discount_pct) == (pc.ANNOUNCED, D("1190"), 16)


def test_general_rule_uses_the_lowest_price_of_the_window_not_the_price_before_the_sale():
    history = _history((90, "100", False), (25, "80", False), (10, "100", False))
    not_lower = _reference(history, "90")                        # 90 není nižší než 80: sleva se neoznamuje
    assert not_lower.state == pc.NOT_A_DISCOUNT and not_lower.reference_price == D("80")
    lower = _reference(history, "70")
    assert (lower.state, lower.reference_price, lower.discount_pct) == (pc.ANNOUNCED, D("80"), 12)   # 12,5 % -> 12


def test_window_boundaries_are_defined_exactly():
    """Okno = [půlnoc dne 30 dní před začátkem slevy (čas tenantu), začátek slevy). Cena, která v okně aspoň okamžik
    platila, do něj patří; cena ukončená před oknem ne; cena platná přesně od začátku slevy je už akční."""
    start = datetime(2026, 10, 12, 10, 0, tzinfo=timezone.utc)
    window = pc.window_start(start, TZ)
    assert window == datetime(2026, 9, 11, 22, 0, tzinfo=timezone.utc)          # 12. 9. 00:00 SELČ

    def result(*rows):
        points = tuple(PricePoint(at, D(price), False) for at, price in rows)
        return pc.reference_from_history(PriceHistory(points, points[0].valid_from), price=D("50"), discount_start=start,
                                         now=start, tz=TZ)

    old = datetime(2026, 7, 1, tzinfo=timezone.utc)
    # 60 platila do okamžiku těsně PŘED oknem -> nepatří do něj; referenční je 100.
    assert result((old, "60"), (window - timedelta(seconds=1), "100")).reference_price == D("100")
    # 60 platila ještě NA začátku okna (nahrazena až vteřinu po něm) -> patří do něj.
    assert result((old, "60"), (window + timedelta(seconds=1), "100")).reference_price == D("60")
    # Cena nastavená přesně na začátku okna do něj patří; předchozí cena už ne.
    assert result((old, "60"), (window, "100")).reference_price == D("100")
    # Cena platná přesně od začátku slevy je akční cena: do okna nepatří.
    assert result((old, "100"), (start, "40")).reference_price == D("100")


def test_window_start_follows_local_calendar_days_across_dst_change():
    # Sleva od 10. 11. 2026 (SEČ): okno od 11. 10. 00:00 SELČ = 10. 10. 22:00 UTC — přes změnu času 25. 10.
    assert pc.window_start(datetime(2026, 11, 10, 9, 0, tzinfo=timezone.utc), TZ) == datetime(2026, 10, 10, 22, 0, tzinfo=timezone.utc)
    # Sleva začínající 23:30 UTC patří v Praze už do dalšího dne.
    assert pc.window_start(datetime(2026, 1, 31, 23, 30, tzinfo=timezone.utc), TZ) == datetime(2026, 1, 1, 23, 0, tzinfo=timezone.utc)


def test_product_on_sale_for_less_than_30_days_uses_lowest_price_since_listing():
    listed = NOW - timedelta(days=12)
    history = _history((12, "34.90", False), (7, "31.90", False))
    result = _reference(history, "24.90", listed=listed)
    assert (result.state, result.reference_price, result.discount_pct) == (pc.ANNOUNCED, D("31.90"), 21)
    # Bez známého data zařazení (dříve prodávané zboží, krátká historie) slevu doložit nelze.
    assert _reference(history, "24.90").state == pc.HISTORY_TOO_SHORT
    # Zařazeno dřív, než historie začala (historie nepokrývá dobu od zařazení) -> nelze doložit.
    assert _reference(history, "24.90", listed=NOW - timedelta(days=20)).state == pc.HISTORY_TOO_SHORT
    # Zařazeno dávno (před oknem) a historie je krátká -> nelze doložit.
    assert _reference(history, "24.90", listed=NOW - timedelta(days=200)).state == pc.HISTORY_TOO_SHORT


def test_progressive_discount_keeps_the_reference_from_before_the_first_reduction():
    history = _history((60, "49.90", False), (10, "39.90", True), (4, "34.90", True))
    result = _reference(history, "29.90")
    assert (result.state, result.reference_price, result.discount_pct) == (pc.ANNOUNCED, D("49.90"), 40)
    assert result.anchor == NOW - timedelta(days=10)             # okno se vztahuje k PRVNÍMU zlevnění řady
    # Krok slevy, který už v historii je (průchod historie ho zapsal), dává stejný výsledek.
    recorded = _history((60, "49.90", False), (10, "39.90", True), (4, "34.90", True), (0, "29.90", True))
    assert _reference(recorded, "29.90") == result


def test_interrupted_series_falls_back_to_the_general_rule():
    # Návrat na původní cenu řadu přeruší: nová sleva se měří nejnižší cenou za 30 dní — tedy i předchozí akcí.
    history = _history((60, "49.90", False), (20, "34.90", True), (8, "49.90", False))
    higher = _reference(history, "39.90")
    assert higher.state == pc.NOT_A_DISCOUNT and higher.reference_price == D("34.90")
    lower = _reference(history, "29.90")
    assert (lower.state, lower.reference_price, lower.discount_pct) == (pc.ANNOUNCED, D("34.90"), 14)
    # Zdražení uvnitř akce (sleva se nezvyšuje) řadu také přeruší: cena není nižší než cena těsně před ní.
    raised = _history((60, "49.90", False), (10, "29.90", True))
    assert _reference(raised, "39.90").state == pc.NOT_A_DISCOUNT
    # ... a další zlevnění po zdražení se měří obecným pravidlem (nejnižší cena okna = 29,90).
    again = _history((60, "49.90", False), (10, "29.90", True), (4, "39.90", True))
    assert _reference(again, "34.90").state == pc.NOT_A_DISCOUNT and _reference(again, "34.90").reference_price == D("29.90")


def test_price_that_is_not_lower_than_the_price_before_the_sale_is_not_a_discount():
    history = _history((60, "50", False))
    assert _reference(history, "50").state == pc.NOT_A_DISCOUNT
    assert _reference(history, "55").state == pc.NOT_A_DISCOUNT
    assert _reference(history, "49.99").state == pc.ANNOUNCED


def test_unprovable_cases_never_produce_a_reference():
    assert _reference(PriceHistory(), "10").state == pc.NO_PRIOR_PRICE                       # žádná historie
    assert _reference(_history((3, "10", True)), "10").state == pc.NO_PRIOR_PRICE            # historie začíná akcí
    assert _reference(_history((40, "30", True)), "10").state == pc.NO_PRIOR_PRICE           # před první slevou nic
    short = _reference(_history((6, "20", False)), "10")                                     # kratší než 30 dní
    assert short.state == pc.HISTORY_TOO_SHORT and short.reference_price is None and short.discount_pct is None
    assert {pc.NO_PRIOR_PRICE, pc.HISTORY_TOO_SHORT, pc.ERP_MISSING} == pc.UNPROVABLE_STATES


@pytest.mark.parametrize("reference,price,expected", [
    ("1190", "990", 16), ("100", "50.01", 49), ("100", "50", 50), ("100", "99.99", 0), ("3", "2", 33), ("29.90", "19.90", 33),
])
def test_discount_percent_is_rounded_down(reference, price, expected):
    assert pc.discount_percent(D(reference), D(price)) == expected


def test_erp_source_takes_the_reference_from_the_integration_field():
    assert pc.reference_from_erp(D("1190"), price=D("990")) == pc.Reference(pc.ANNOUNCED, D("1190"), 16)
    assert pc.reference_from_erp(None, price=D("990")).state == pc.ERP_MISSING
    assert pc.reference_from_erp(D("0"), price=D("990")).state == pc.ERP_MISSING
    assert pc.reference_from_erp(D("900"), price=D("990")).state == pc.NOT_A_DISCOUNT


# ============================================================================================ CELÁ CENOVKA

def test_evaluate_platform_source_announces_only_a_provable_discount():
    rules = _rules()
    product = _product(package_quantity=D("1"), package_unit="ks")
    pricing = _pricing("1990", "990", starts_at=NOW - timedelta(hours=1))
    golden = _history((45, "1590", False), (28, "1470", False), (20, "1190", False), (5, "1990", False))
    announced = pc.evaluate(product, pricing, rules, history=golden, now=NOW)
    assert (announced.discount_state, announced.reference_price_30d, announced.discount_pct) == (pc.ANNOUNCED, D("1190"), 16)
    assert announced.announce_discount and announced.original_price == D("1190") and announced.issues == 0
    assert announced.legal()["reference_price_30d"] == D("1190") and announced.legal()["discount_pct"] == 16

    unprovable = pc.evaluate(product, pricing, rules, history=_history((6, "1990", False)), now=NOW)
    assert unprovable.discount_state == pc.HISTORY_TOO_SHORT and not unprovable.announce_discount
    assert unprovable.original_price is None and unprovable.shown_discount_pct is None
    assert unprovable.reference_price_30d is None and unprovable.discount_pct is None
    assert unprovable.issue_codes() == ["REFERENCE_MISSING"]
    assert pc.evaluate(product, pricing, rules, history=None, now=NOW).issue_codes() == ["REFERENCE_MISSING"]
    # Cena, která není akce, žádnou slevu ani výjimku nemá — a historii nepotřebuje.
    base = pc.evaluate(product, _pricing("1990"), rules, history=None, now=NOW)
    assert (base.discount_state, base.announce_discount, base.issues) == (pc.NOT_PROMO, False, 0)
    assert not pc.needs_history(product, _pricing("1990"), rules) and pc.needs_history(product, pricing, rules)


def test_evaluate_perishable_goods_skip_the_30_day_rule():
    rules = _rules(perishable_categories=["Pečivo"])
    pricing = _pricing("39.90", "29.90")
    for product in (_product(category="pečivo"), _product(category="maso", perishable=True)):
        result = pc.evaluate(product, pricing, rules, history=None, now=NOW)
        assert result.discount_state == pc.PERISHABLE and result.announce_discount
        assert result.reference_price_30d is None and result.discount_pct is None        # referenční cena se neuvádí
        assert (result.original_price, result.shown_discount_pct) == (D("39.90"), 25)
        assert not result.issues & pc.ISSUE_REFERENCE_MISSING and not pc.needs_history(product, pricing, rules)
    # Příznak produktu přebíjí kategorii.
    kept = _product(category="pečivo", perishable=False)
    assert pc.needs_history(kept, pricing, rules)
    assert pc.evaluate(kept, pricing, rules, history=None, now=NOW).discount_state == pc.NO_PRIOR_PRICE


def test_evaluate_erp_source_and_missing_field():
    rules = _rules(source="ERP")
    pricing = _pricing("1990", "990")
    ok = pc.evaluate(_product(erp_reference_price_30d=D("1190")), pricing, rules, history=None, now=NOW)
    assert (ok.discount_state, ok.reference_price_30d, ok.discount_pct) == (pc.ANNOUNCED, D("1190"), 16)
    missing = pc.evaluate(_product(), pricing, rules, history=None, now=NOW)
    assert missing.discount_state == pc.ERP_MISSING and not missing.announce_discount
    assert "REFERENCE_MISSING" in missing.issue_codes()
    assert not pc.needs_history(_product(), pricing, rules)                                # zdroj ERP historii nečte


# ============================================================================================ JEDNOTKOVÁ CENA

@pytest.mark.parametrize("quantity,unit,price,expected", [
    ("250", "g", "59.90", ("239.60", "kg")),
    ("1.5", "kg", "44.90", ("29.93", "kg")),
    ("330", "ml", "19.90", ("60.30", "l")),
    ("2", "l", "199.90", ("99.95", "l")),
    ("10", "m", "89.00", ("8.90", "m")),
    ("6", "ks", "89.90", ("14.98", "ks")),
])
def test_unit_price_units(quantity, unit, price, expected):
    value, shown_unit, missing = pc.unit_price_of(_product(package_quantity=D(quantity), package_unit=unit), D(price), _rules())
    assert (str(value), shown_unit, missing) == (*expected, False)


def test_unit_price_per_100_for_configured_categories():
    rules = _rules(unit_price={"per_100_categories": ["Koření", "parfémy"]})
    assert pc.unit_price_of(_product(category="koření", package_quantity=D("20"), package_unit="g"), D("24.90"), rules) \
        == (D("124.50"), "100 g", False)
    assert pc.unit_price_of(_product(category="PARFÉMY", package_quantity=D("50"), package_unit="ml"), D("899"), rules) \
        == (D("1798.00"), "100 ml", False)                       # 899 Kč / 50 ml = 1 798 Kč za 100 ml
    # Jiná kategorie zůstává na 1 kg; kusové zboží se na 100 nepřevádí.
    assert pc.unit_price_of(_product(category="mouka", package_quantity=D("20"), package_unit="g"), D("24.90"), rules)[1] == "kg"
    assert pc.unit_price_of(_product(category="koření", package_quantity=D("3"), package_unit="ks"), D("30"), rules)[1] == "ks"


@pytest.mark.parametrize("quantity,price,expected", [
    ("3", "10.00", "3.33"),        # 3,333… -> 3,33
    ("3", "20.00", "6.67"),        # 6,666… -> 6,67
    ("8", "1.00", "0.13"),         # 0,125 -> 0,13 (polovina nahoru, ne bankovní zaokrouhlení)
    ("8", "3.00", "0.38"),         # 0,375 -> 0,38
    ("400", "0.01", "0.00"),       # 0,000025 -> 0,00
])
def test_unit_price_rounds_half_up_to_hellers(quantity, price, expected):
    assert str(pc.unit_price_of(_product(package_quantity=D(quantity), package_unit="ks"), D(price), _rules())[0]) == expected


def test_weighed_goods_show_the_selling_price_as_the_unit_price():
    apples = _product(package_unit="kg", price_per_unit=True)
    assert pc.unit_price_of(apples, D("39.90"), _rules()) == (D("39.90"), "kg", False)
    # I vážené zboží lze zobrazit za 100 g.
    assert pc.unit_price_of(_product(category="šunka", package_unit="kg", price_per_unit=True), D("349"),
                            _rules(unit_price={"per_100_categories": ["šunka"]})) == (D("34.90"), "100 g", False)


def test_missing_data_is_an_exception_only_where_the_unit_price_is_required():
    everywhere = _rules()
    assert pc.unit_price_of(_product(), D("14.90"), everywhere) == (None, None, True)
    assert pc.unit_price_of(_product(package_unit="g"), D("14.90"), everywhere) == (None, None, True)      # chybí množství
    assert pc.unit_price_of(_product(package_quantity=D("250")), D("14.90"), everywhere) == (None, None, True)  # chybí jednotka
    selected = _rules(unit_price={"required_categories": ["mléčné"], "exempt_categories": ["tisk"]})
    assert pc.unit_price_of(_product(category="Mléčné"), D("14.90"), selected) == (None, None, True)
    assert pc.unit_price_of(_product(category="drogerie"), D("14.90"), selected) == (None, None, False)
    # Vyňatá kategorie: jednotková cena se neuvádí, ani když údaje jsou.
    assert pc.unit_price_of(_product(category="tisk", package_quantity=D("1"), package_unit="kg"), D("14.90"), selected) \
        == (None, None, False)
    # Jeden kus: jednotková cena je shodná s prodejní — neuvádí se a nic nechybí.
    assert pc.unit_price_of(_product(package_quantity=D("1"), package_unit="ks"), D("14.90"), everywhere) == (None, None, False)
    result = pc.evaluate(_product(), _pricing("14.90"), everywhere, history=None, now=NOW)
    assert result.issue_codes() == ["UNIT_PRICE_MISSING"] and result.unit_price is None


# ============================================================================================ OVOCE A ZELENINA

def test_produce_fields_are_required_and_shown_per_category_configuration():
    rules = _rules(unit_price={"required_categories": []},
                   produce={"origin_categories": ["ovoce", "zelenina"], "quality_class_categories": ["ovoce"],
                            "variety_categories": ["ovoce"]})
    apples = _product(category="Ovoce", country_of_origin="Česká republika", quality_class="I.", variety="Jonagold")
    assert pc.produce_info(apples, rules) == (
        {"country_of_origin": "Česká republika", "quality_class": "I.", "variety": "Jonagold"}, False)
    # Zelenina vyžaduje jen původ: třída a odrůda se nezobrazí, ani když je produkt má.
    carrot = _product(category="zelenina", country_of_origin="Polsko", quality_class="II.", variety="Nantes")
    assert pc.produce_info(carrot, rules) == ({"country_of_origin": "Polsko"}, False)
    # Chybějící povinný údaj: zobrazí se dostupné údaje a vznikne výjimka.
    partial = _product(category="ovoce", country_of_origin="Itálie", variety="  ")
    shown, missing = pc.produce_info(partial, rules)
    assert shown == {"country_of_origin": "Itálie"} and missing
    result = pc.evaluate(partial, _pricing("39.90"), rules, history=None, now=NOW)
    assert result.issue_codes() == ["PRODUCE_INFO_MISSING"] and result.country_of_origin == "Itálie" and result.variety is None
    # Mimo konfigurované kategorie se nic nevyžaduje ani nezobrazuje.
    assert pc.produce_info(_product(category="pečivo", country_of_origin="ČR"), rules) == ({}, False)
    assert pc.produce_info(_product(country_of_origin="ČR"), rules) == ({}, False)


# ============================================================================================ KONFIGURACE

def test_configuration_is_validated_and_never_guessed():
    assert _rules().unit_price_required is None and _rules().timezone == "Europe/Prague" and _rules().enabled
    for bad in ({"unknown": 1}, {"unit_price": {"per_100": []}}, {"produce": {"origin": []}},
                {"perishable_categories": "pečivo"}, {"unit_price": {"required_categories": [1]}}):
        with pytest.raises(ValueError):
            _rules(**bad)
    with pytest.raises(ValueError):
        pc.parse_rules(enabled=True, reference_source="GUESS", timezone_name=None, config={}, default_timezone="Europe/Prague")
    with pytest.raises(ValueError):
        pc.parse_rules(enabled=True, reference_source="ERP", timezone_name="Mars/Olympus", config={}, default_timezone="Europe/Prague")
    assert pc.TenantRules().enabled is False                                    # výchozí stav: vypnuto
    assert sorted(pc.ISSUES.values()) == [1, 2, 4, 8, 16] and set(pc.ISSUES) == set(pc.ISSUE_LABELS)
