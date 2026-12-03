"""
Testy výchozích šablon tenantu (app/seed.py): "Základní šablona" + "Akční šablona".

TEST A: ensure_default_templates je idempotentní (žádné duplicity při opakování).
TEST B: výchozí šablona tenantu (nejstarší publikovaná) zůstává "Základní šablona",
        i když vznikla i "Akční šablona".
TEST C: upgrade_default_templates: netknutý původní seed -> nová publikovaná verze,
        stará verze zůstává v historii; opakování je no-op.
TEST D: upgrade nikdy nepřepíše ručně upravenou publikovanou verzi.
"""
from app.models.esl import ESLTemplate, ESLTemplateVersion
from app.seed import (
    BASIC_TEMPLATE_ELEMENTS, BASIC_TEMPLATE_NAME, LEGACY_BASIC_ELEMENTS, PROMO_TEMPLATE_ELEMENTS,
    PROMO_TEMPLATE_NAME, ensure_default_templates, upgrade_default_templates,
)
from app.services.esl_update_service import _get_default_template_version


def _templates(db, tenant):
    return db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id).all()


def _versions(db, template):
    return (
        db.query(ESLTemplateVersion).filter(ESLTemplateVersion.template_id == template.id)
        .order_by(ESLTemplateVersion.version).all()
    )


def _by_name(db, tenant, name):
    return db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.name == name).one()


def _legacy_seeded_tenant(db, tenant):
    """Tenant tak, jak ho vytvořil seed PŘED novým layoutem: jen Základní šablona v1 (legacy)."""
    basic = ESLTemplate(tenant_id=tenant.id, name=BASIC_TEMPLATE_NAME, display_width=296, display_height=128)
    db.add(basic)
    db.commit()
    db.refresh(basic)
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=basic.id, version=1, is_published=True,
        elements=[dict(e) for e in LEGACY_BASIC_ELEMENTS],
    ))
    db.commit()
    return basic


# --- TEST A -----------------------------------------------------------------

def test_ensure_default_templates_creates_both_and_is_idempotent(db, tenant):
    first = ensure_default_templates(db, tenant)
    assert first, "první běh musí něco vytvořit"

    assert ensure_default_templates(db, tenant) == []          # druhý běh: no-op
    assert ensure_default_templates(db, tenant) == []

    assert sorted(t.name for t in _templates(db, tenant)) == sorted([BASIC_TEMPLATE_NAME, PROMO_TEMPLATE_NAME])
    for name, expected in ((BASIC_TEMPLATE_NAME, BASIC_TEMPLATE_ELEMENTS), (PROMO_TEMPLATE_NAME, PROMO_TEMPLATE_ELEMENTS)):
        template = _by_name(db, tenant, name)
        assert (template.display_width, template.display_height) == (296, 128)
        versions = _versions(db, template)
        assert [(v.version, v.is_published) for v in versions] == [(1, True)]
        assert versions[0].elements == expected


def test_ensure_default_templates_does_not_touch_existing_templates(db, tenant):
    basic = _legacy_seeded_tenant(db, tenant)

    ensure_default_templates(db, tenant)

    assert [(v.version, v.is_published) for v in _versions(db, basic)] == [(1, True)]
    assert _versions(db, basic)[0].elements == LEGACY_BASIC_ELEMENTS   # seed nikdy nepřepisuje existující verzi
    assert _by_name(db, tenant, PROMO_TEMPLATE_NAME) is not None


# --- TEST B -----------------------------------------------------------------

def test_tenant_default_template_stays_the_basic_one(db, tenant):
    ensure_default_templates(db, tenant)

    default_version = _get_default_template_version(db, tenant.id)

    assert default_version.template_id == _by_name(db, tenant, BASIC_TEMPLATE_NAME).id
    assert default_version.elements == BASIC_TEMPLATE_ELEMENTS


def test_upgrade_of_existing_tenant_keeps_basic_as_default_template(db, tenant):
    basic = _legacy_seeded_tenant(db, tenant)

    upgrade_default_templates(db, tenant)

    assert _get_default_template_version(db, tenant.id).template_id == basic.id


# --- TEST C -----------------------------------------------------------------

def test_upgrade_publishes_new_layout_for_untouched_legacy_seed_and_keeps_history(db, tenant):
    basic = _legacy_seeded_tenant(db, tenant)

    log = upgrade_default_templates(db, tenant)

    versions = _versions(db, basic)
    assert [(v.version, v.is_published) for v in versions] == [(1, False), (2, True)]
    assert versions[0].elements == LEGACY_BASIC_ELEMENTS        # historie zachována (možný návrat)
    assert versions[1].elements == BASIC_TEMPLATE_ELEMENTS
    assert _versions(db, _by_name(db, tenant, PROMO_TEMPLATE_NAME))[0].elements == PROMO_TEMPLATE_ELEMENTS
    assert any("verze 2" in line for line in log)


def test_upgrade_is_idempotent(db, tenant):
    basic = _legacy_seeded_tenant(db, tenant)
    upgrade_default_templates(db, tenant)

    second = upgrade_default_templates(db, tenant)

    assert [(v.version, v.is_published) for v in _versions(db, basic)] == [(1, False), (2, True)]
    assert len(_templates(db, tenant)) == 2
    assert all("publikována" not in line and "Vytvořena" not in line for line in second)


# --- TEST D -----------------------------------------------------------------

def test_upgrade_never_overwrites_manually_edited_published_template(db, tenant):
    basic = _legacy_seeded_tenant(db, tenant)
    edited = [dict(LEGACY_BASIC_ELEMENTS[0], size=20)]           # uživatel šablonu upravil
    version = _versions(db, basic)[0]
    version.elements = edited
    db.commit()

    log = upgrade_default_templates(db, tenant)

    versions = _versions(db, basic)
    assert [(v.version, v.is_published) for v in versions] == [(1, True)]
    assert versions[0].elements == edited
    assert any("NEPŘEPISUJI" in line for line in log)
    assert _by_name(db, tenant, PROMO_TEMPLATE_NAME) is not None   # chybějící Akční šablona se doplní
