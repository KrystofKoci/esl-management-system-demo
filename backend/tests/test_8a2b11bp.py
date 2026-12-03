"""
8A-2B-11BP — bezpečnost pravidla „nezměněný obraz se při dorovnání neposílá“ (ADR 8A-2B-11BP/2) a čitelnost zákonných
údajů (ADR 8A-2B-11BP/3).
DOROVNÁNÍ: potvrzený obsah shodný s novým -> nic · DRIFT -> operace · UNCONFIRMED / UNKNOWN -> operace, nikdy tiché
přeskočení · FAILED v backoffu -> až po backoffu · údaj produktu, který obraz nemění / mění.
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11bp.py -v`
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from app.models.auth import RoleName
from app.models.esl import ESLUpdateJob, ESLUpdateJobItem, JobStatus
from app.models.hardware_operation import HardwareOperation
from app.services import price_compliance_service
from test_8a2b10_render_pipeline import _fresh_render_state  # noqa: F401 — čistá cache artefaktů
from test_8a2b11b_price_compliance import _enable, _fresh_hints, _shown, _update, client, world  # noqa: F401
from test_recovery_2 import _auth, _user


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _ops(db, device) -> int:
    db.rollback()
    return db.query(HardwareOperation).filter(HardwareOperation.device_id == device.id).count()


def _refresh(db, world) -> dict:
    db.rollback()
    result = price_compliance_service.refresh_labels(db, world.tenant.id)
    db.rollback()
    db.refresh(world.device)
    return result


@pytest.fixture()
def delivered(db, world):  # noqa: F811
    """Tenant se zapnutými náležitostmi; cenovka má doručený a POTVRZENÝ obsah (IN_SYNC)."""
    _enable(db, world)
    assert _update(db, world).status == JobStatus.SUCCESS
    device = world.device
    assert device.display_sync_state == "IN_SYNC" and device.confirmed_fingerprint == device.desired_fingerprint
    return world


# ============================================================================================ DOROVNÁNÍ

def test_confirmed_content_equal_to_the_new_content_is_not_sent_again(db, delivered):
    before, fingerprint = _ops(db, delivered.device), delivered.device.desired_fingerprint
    for _ in range(2):                                          # dvě dorovnání po sobě
        result = _refresh(db, delivered)
        assert (result["devices"], result["skipped_backoff"]) == (1, 0)
        items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_(result["job_ids"])).all()
        assert [(item.status, item.hardware_operation_id) for item in items] == [(JobStatus.SUCCESS, None)]
    assert _ops(db, delivered.device) == before
    assert delivered.device.desired_fingerprint == fingerprint and delivered.device.display_sync_state == "IN_SYNC"


def test_drift_is_sent_again_even_when_the_desired_content_did_not_change(db, delivered):
    """Zpětné čtení nesouhlasí: požadovaný otisk je stejný jako minule, ale POTVRZENÝ je jiný -> operace vznikne."""
    device, before = delivered.device, _ops(db, delivered.device)
    desired = device.desired_fingerprint
    device.confirmed_fingerprint, device.display_sync_state = "f" * 64, "DRIFT"
    db.commit()
    _refresh(db, delivered)
    assert _ops(db, device) == before + 1
    assert device.desired_fingerprint == desired and device.display_sync_state == "IN_SYNC"      # simulátor obsah potvrdil
    assert device.confirmed_fingerprint == desired


@pytest.mark.parametrize("state,confirmed", [("UNCONFIRMED", "same"), ("UNCONFIRMED", None), ("UNKNOWN", None), ("PENDING", None)])
def test_unconfirmed_or_unknown_content_is_never_silently_skipped(db, delivered, state, confirmed):
    device, before = delivered.device, _ops(db, delivered.device)
    device.display_sync_state = state
    device.confirmed_fingerprint = device.desired_fingerprint if confirmed == "same" else None
    if confirmed is None:
        device.confirmed_at = None
    db.commit()
    result = _refresh(db, delivered)
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_(result["job_ids"])).one()
    assert _ops(db, device) == before + 1 and item.hardware_operation_id is not None      # operace, ne tiché přeskočení
    assert device.display_sync_state == "IN_SYNC"


def test_failed_device_is_retried_by_refresh_only_after_its_backoff(db, delivered):
    device, before = delivered.device, _ops(db, delivered.device)
    device.display_sync_state, device.confirmed_fingerprint, device.confirmed_at = "FAILED", None, None
    device.delivery_failures, device.delivery_retry_after = 2, _now() + timedelta(minutes=10)
    device.delivery_backoff_reason = "command_rejected"
    db.commit()
    for _ in range(3):                                          # opakovaná dorovnání během backoffu: nic
        result = _refresh(db, delivered)
        assert (result["devices"], result["skipped_backoff"], result["jobs"]) == (0, 1, 0)
    assert _ops(db, device) == before and device.display_sync_state == "FAILED"
    device.delivery_retry_after = _now() - timedelta(seconds=1)  # backoff uplynul
    db.commit()
    result = _refresh(db, delivered)
    assert (result["devices"], result["skipped_backoff"]) == (1, 0) and _ops(db, device) == before + 1
    assert device.display_sync_state == "IN_SYNC" and device.delivery_retry_after is None


def test_product_data_change_sends_only_when_the_image_changes(db, delivered):
    headers = _auth(_user(db, delivered.tenant, RoleName.TENANT_ADMIN))
    url, device = f"/api/products/{delivered.product.id}", delivered.device
    before, fingerprint = _ops(db, device), device.desired_fingerprint
    jobs = lambda: db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == delivered.tenant.id,  # noqa: E731
                                                 ESLUpdateJob.reason == "PRODUCT_DATA_CHANGE").count()
    # Odrůda u kategorie, která ji nevyžaduje: údaj se změnil (job vznikne), obraz ne -> žádná operace.
    assert client.patch(url, json={"variety": "Jonagold"}, headers=headers).status_code == 200
    db.refresh(device)
    assert jobs() == 1 and _ops(db, device) == before and device.desired_fingerprint == fingerprint
    # Balení mění jednotkovou cenu, tedy obraz -> operace.
    assert client.patch(url, json={"package_quantity": 500}, headers=headers).status_code == 200
    db.refresh(device)
    assert jobs() == 2 and _ops(db, device) == before + 1 and device.desired_fingerprint != fingerprint
    assert _shown(db, device)["unit_price"] == "119.80"


# ============================================================================================ ČITELNOST

import uuid  # noqa: E402

import render_catalog as catalog  # noqa: E402
from app.models.hardware import ESLDeviceModel  # noqa: E402
from app.models.price_compliance import SellingPriceHistory  # noqa: E402
from app.models.store_summary import StoreOperationalSummary  # noqa: E402
from app.render.formatting import NBSP  # noqa: E402
from app.services import price_compliance as pc  # noqa: E402
from app.services import store_summary_service  # noqa: E402
from test_process_job_item_effective_pricing import _full_campaign  # noqa: E402

MINUS = chr(0x2212)


def _parsed(**config) -> pc.TenantRules:
    return pc.parse_rules(enabled=True, reference_source="PLATFORM", timezone_name=None, config=config,
                          default_timezone="Europe/Prague")


@pytest.mark.parametrize("mm,dpi,expected", [
    ("2.2", None, 10),      # výchozí: 2,2 mm při 112 dpi (2,9" 296×128) = 9,7 px -> 10 px
    ("2.2", 120, 11), ("2.2", 130, 12), ("2.2", 300, 26), ("1.8", 112, 8), ("3.0", 112, 14), ("2.54", 100, 10),
])
def test_minimum_font_size_is_physical_and_follows_the_device_dpi(mm, dpi, expected):
    rules = _parsed(legibility={"min_text_height_mm": float(mm)})
    assert rules.min_font_px(dpi) == expected
    assert _parsed().min_text_height_mm == pc.DEFAULT_MIN_TEXT_HEIGHT_MM and _parsed().reference_wording == "FULL"
    assert _parsed(legibility={"default_dpi": 200}).min_font_px(None) == 18       # zařízení bez modelu: default_dpi


@pytest.mark.parametrize("bad", [
    {"legibility": {"min_text_height_mm": 0.1}}, {"legibility": {"min_text_height_mm": "velké"}},
    {"legibility": {"default_dpi": 10}}, {"legibility": {"font": 3}}, {"reference_wording": "TINY"},
])
def test_legibility_configuration_is_validated(bad):
    with pytest.raises(ValueError):
        _parsed(**bad)


def _texts(render_input) -> list[str]:
    return catalog.texts(render_input)


def test_full_wording_that_does_not_fit_is_not_announced_and_short_wording_fits():
    """Legacy 296×128: plné znění by šlo jen písmem 8 px (< 10 px) -> sleva se neoznamuje; kratší znění se vejde."""
    full = catalog.build("l_full_wording_too_small_legacy", "BW")
    assert full.reference_price_30d is None and full.discount_pct is None and full.price == "990.00"
    assert not [t for t in _texts(full) if "%" in t or "Nejnižší" in t] and "AKCE" in _texts(full)
    short = catalog.build("c_discount_with_reference", "BW")
    assert (short.reference_price_30d, short.discount_pct) == ("1190.00", 16)
    assert f"Nejnižší cena 30 dní: 1{NBSP}190,00{NBSP}Kč" in _texts(short) and f"{MINUS}16{NBSP}%" in _texts(short)
    # Větší model (400×300, 120 dpi, minimum 11 px): plné znění se vejde.
    big = catalog.build("l_full_wording_model_400x300", "BW")
    assert (big.profile.width, big.profile.height, big.profile.dpi) == (400, 300, 120)
    assert f"Nejnižší cena za 30 dní před slevou: 1{NBSP}190,00{NBSP}Kč" in _texts(big) and big.discount_pct == 16
    assert f"Nejnižší cena 30 dní: 1{NBSP}190,00{NBSP}Kč" in _texts(catalog.build("l_short_wording_model_400x300", "BW"))


def _snapshot(name: str, palette: str = "BW") -> dict:
    from app.services.render_service import build_render_input
    case = catalog.CASES[name]
    base, effective = case["price"]
    pricing = catalog._pricing(base, effective, ends_at=case.get("ends_at"), starts_at=case.get("starts_at"))
    _input, snapshot = build_render_input(
        case["template"], case["product"], pricing, profile=catalog.profile_for(case, palette),
        compliance=catalog.compliance_for(case, pricing), rules=case["rules"])
    return snapshot["price_compliance"]


def test_legibility_exceptions_are_reported_with_the_label():
    too_small = _snapshot("l_full_wording_too_small_legacy")
    assert too_small["discount_state"] == pc.LABEL_TOO_SMALL and too_small["announce_discount"] is False
    assert too_small["issues"] == ["LABEL_TOO_SMALL_DISCOUNT"] and too_small["issues_mask"] == 8 and too_small["min_font_px"] == 10
    assert _snapshot("c_discount_with_reference")["issues"] == [] and _snapshot("l_full_wording_model_400x300")["min_font_px"] == 11
    # Povinné údaje se zobrazí vždy; úzký prvek / písmo šablony pod minimem = výjimka, ne vynechání.
    required = _snapshot("l_required_info_too_small_legacy")
    assert required["issues"] == ["LABEL_TOO_SMALL_REQUIRED"] and required["unit_price"] == "39.90"
    shown = catalog.build("l_required_info_too_small_legacy", "BW")
    assert shown.unit_price == "39.90" and shown.country_of_origin == "Česká republika"
    # Bez pravidel tenantu (vypnuté náležitosti) se nic nekontroluje a vstup je stejný jako dřív.
    from app.services.render_service import build_render_input
    case = catalog.CASES["price_cs"]
    plain, snapshot = build_render_input(case["template"], case["product"], catalog._pricing("29.90"),
                                         profile=catalog.profile_for(case, "BW"), rules=catalog.RULES_FULL)
    assert "price_compliance" not in snapshot and plain == catalog.build("price_cs", "BW")


def _golden_sale(db, world) -> None:
    """Kontrolní příklad v databázi: historie 1590 / 1470 / 1190 / 1990 a akce 990."""
    world.product.base_price, world.product.package_quantity, world.product.package_unit = Decimal("1990"), Decimal("1"), "ks"
    for days, price in ((45, "1590"), (28, "1470"), (20, "1190"), (5, "1990")):
        db.add(SellingPriceHistory(tenant_id=world.tenant.id, store_id=world.store.id, product_id=world.product.id,
                                   price=Decimal(price), currency="CZK", valid_from=_now() - timedelta(days=days),
                                   source="BASE", is_promo=False, origin="DEMO"))
    db.commit()
    _full_campaign(db, world.tenant, world.store, world.product, Decimal("990"),
                   starts_at=_now() - timedelta(hours=1), ends_at=_now() + timedelta(days=3))


def test_label_too_small_for_the_discount_is_an_exception_and_counter_equals_list(db, world):  # noqa: F811
    """Výchozí konfigurace (plné znění, 2,2 mm) na cenovce 296×128: sleva se neoznamuje, zařízení má výjimku
    „cenovka příliš malá pro oznámení slevy“, čítač souhrnu = seznam; kratší znění výjimku zruší."""
    _golden_sale(db, world)
    _enable(db, world, config={})                                              # výchozí: plné znění, minimum 2,2 mm
    assert _update(db, world).status == JobStatus.SUCCESS                      # cenovka se vyrenderuje s cenou
    shown = _shown(db, world.device)
    assert shown["price"] == "990.00" and "reference_price_30d" not in shown and "discount_pct" not in shown
    assert not [e["text"] for e in shown["elements"] if "%" in e.get("text", "") or "Nejnižší" in e.get("text", "")]
    assert world.device.price_compliance_issues == pc.ISSUE_LABEL_TOO_SMALL_DISCOUNT

    db.rollback()
    store_summary_service.recompute(db)
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == world.store.id).one()
    assert (summary.device_label_too_small_discount, summary.device_label_too_small_required, summary.device_reference_missing) == (1, 0, 0)
    assert store_summary_service.is_exception_row(summary)
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    link = store_summary_service.counter_links(world.store.id)["device_label_too_small_discount"]
    page = client.get(link["endpoint"], params=link["params"], headers=headers).json()
    assert link["params"]["compliance_issue"] == "LABEL_TOO_SMALL_DISCOUNT" and page["total"] == 1
    assert page["items"][0]["price_compliance_issues"] == ["LABEL_TOO_SMALL_DISCOUNT"]
    assert client.get("/api/esl", params={"compliance_issue": "LABEL_TOO_SMALL_REQUIRED"}, headers=headers).json()["total"] == 0
    listed = client.get("/api/stores/summary", params={"has_compliance_issue": "true"}, headers=headers).json()
    assert [row["store_id"] for row in listed["items"]] == [str(world.store.id)]

    # Kratší znění (konfigurace tenantu): oznámení se vejde, výjimka zmizí.
    _enable(db, world, config={"reference_wording": "SHORT"})
    _refresh(db, world)
    shown = _shown(db, world.device)
    assert (shown["reference_price_30d"], shown["discount_pct"]) == ("1190.00", 16) and world.device.price_compliance_issues == 0
    assert f"Nejnižší cena 30 dní: 1{NBSP}190,00{NBSP}Kč" in [e.get("text") for e in shown["elements"]]


def test_minimum_follows_the_dpi_of_the_device_model(db, world):  # noqa: F811
    """Zařízení s modelem z katalogu DeviceModel: minimum se přepočítá jeho dpi (ne výchozím)."""
    from app.models.esl import ESLRender
    _golden_sale(db, world)
    _enable(db, world, config={"reference_wording": "SHORT"})
    item = _update(db, world)
    legacy = db.get(ESLRender, item.render_id).rendered_data["price_compliance"]
    assert legacy["min_font_px"] == 10 and legacy["issues"] == []
    # Model s vysokým dpi: stejná šablona 296 px má písmo 10 px pod minimem (300 dpi -> 26 px) -> sleva se neoznámí
    # a povinný údaj (jednotková cena se tu neuvádí; původ žádný) výjimku nemá.
    model = ESLDeviceModel(adapter_key="simulator", external_model_code=f"M-{uuid.uuid4().hex[:8]}", name="Test 400x300",
                           display_width=400, display_height=300, dpi=300, color_palette=["black", "white", "red"],
                           render_format="PNG")
    db.add(model)
    db.commit()
    world.device.device_model_id = model.id
    db.commit()
    from app.services import render_profile
    render_profile.forget_models()
    item = _update(db, world)
    dense = db.get(ESLRender, item.render_id).rendered_data["price_compliance"]
    assert dense["min_font_px"] == 26 and dense["issues"] == ["LABEL_TOO_SMALL_DISCOUNT"] and dense["announce_discount"] is False
    assert world.device.price_compliance_issues == pc.ISSUE_LABEL_TOO_SMALL_DISCOUNT
    assert (_shown(db, world.device)["profile"]["width"], _shown(db, world.device)["profile"]["dpi"]) == (400, 300)
