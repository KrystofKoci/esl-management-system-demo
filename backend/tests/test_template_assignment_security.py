"""
PROMO-3A0: tenant-safe přiřazení a vykreslení ESL šablon.

Assign endpoint (POST /api/esl/{id}/assign):
  1 šablona stejného tenantu se přiřadí · 2 cizí tenant = 404, zařízení beze změny ·
  3 neexistující = stejná 404 (žádný únik existence) · 4 neaktivní = 400 ·
  5 neplatné UUID = řízená 422 (ne 500); prázdný řetězec = "nezadáno" (kompatibilita)
process_job_item (obrana do hloubky, i pro už existující nekonzistentní data):
  6 nejvyšší PUBLIKOVANÁ verze vlastní přiřazené šablony · 7 cizí šablona se nikdy nevykreslí ·
  8 cizí šablona -> výchozí šablona vlastního tenantu · 9 neaktivní -> výchozí ·
  10 bez publikované verze -> výchozí (jako dřív) · 11 NULL -> výchozí (beze změny) ·
  + fallback je tenant-scoped, zařízení jiného tenantu v jobu se nezpracuje
"""
import uuid
from decimal import Decimal

from fastapi.testclient import TestClient

from app.adapters.esl.registry import get_adapter
from app.main import app
from app.models.esl import (
    ESLAssignment, ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJobItem,
    JobStatus, TemplateRole,
)
from app.models.product import Product
from app.models.tenant import Tenant
from app.services.esl_update_service import create_update_job, process_job_item

client = TestClient(app)


def _product(db, tenant):
    p = Product(tenant_id=tenant.id, name="Produkt", base_price=Decimal("100.00"), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _template(db, tenant, marker, *, active=True, versions=((1, True),), role=TemplateRole.CUSTOM.value):
    """
    Šablona s verzemi [(číslo, published)]; každá verze vykreslí text f"{marker}-v{n}".

    PROMO-3A3B: `role` výchozí zůstává CUSTOM (beze změny oproti PROMO-3A0) —
    FIXED-path testy (explicitně přiřazené "ASSIGNED"/"INACTIVE"/"DRAFT-ONLY"/
    "FOREIGN" šablony) na roli vůbec nezávisí (`_get_assigned_template_version`
    ji nefiltruje). Testy, které simulují "tenantovu kanonickou šablonu" jako
    cíl AUTO/role-based fallbacku (žádná vlastní/použitelná přiřazená šablona,
    beze stavu promo -> BASE), musí explicitně předat `role=TemplateRole.BASIC.value`
    — viz `select_template_version`/`_select_canonical_basic_template_version`
    v `esl_update_service.py`. NESMÍ se stát výchozí pro celý helper: víc než
    jedna AKTIVNÍ BASIC šablona ve stejném tenantu porazí DB partial unique
    index `uq_esl_templates_one_active_basic_per_tenant` (a několik testů v
    tomto souboru zakládá dvě aktivní šablony ve stejném tenantu).
    """
    t = ESLTemplate(
        tenant_id=tenant.id, name=f"{marker} {uuid.uuid4().hex[:6]}", display_width=296, display_height=128,
        is_active=active, role=role,
    )
    db.add(t)
    db.commit()
    db.refresh(t)
    version_rows = {}
    for number, published in versions:
        v = ESLTemplateVersion(
            tenant_id=tenant.id, template_id=t.id, version=number, is_published=published,
            elements=[{"type": "TEXT", "x": 5, "y": 5, "width": 200, "height": 20, "font": "default", "size": 12,
                       "alignment": "left", "data_binding": None, "visibility_condition": None,
                       "static_text": f"{marker}-v{number}"}],
        )
        db.add(v)
        db.commit()
        db.refresh(v)
        version_rows[number] = v
    return t, version_rows


def _device(db, tenant, product=None, template=None):
    hw = f"TPLSEC-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
        assigned_product_id=product.id if product else None,
        assigned_template_id=template.id if template else None, status=ESLStatus.UNKNOWN,
    )
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"tplsec-other-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _headers(tenant, admin_user):
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant.slug, "email": admin_user.email, "password": "test1234"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


def _assign(device, product, headers, **body):
    return client.post(f"/api/esl/{device.id}/assign", json={"product_id": str(product.id), **body}, headers=headers)


def _latest_render(db, device):
    return (
        db.query(ESLRender).filter(ESLRender.esl_device_id == device.id)
        .order_by(ESLRender.created_at.desc()).first()
    )


def _texts(render):
    return [e["text"] for e in render.rendered_data["elements"]]


def _process(db, tenant, device):
    """Jeden pokus zpracování položky (přímo process_job_item — bez Celery plánování retry)."""
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)
    return item


def _assert_device_untouched(db, device):
    db.refresh(device)
    assert device.assigned_product_id is None
    assert device.assigned_template_id is None
    assert device.desired_price is None
    assert db.query(ESLAssignment).filter(ESLAssignment.esl_device_id == device.id).count() == 0
    assert db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).count() == 0


# --- ASSIGN endpoint -----------------------------------------------------------------------------

def test_same_tenant_active_template_can_be_assigned(db, tenant, admin_user):
    _template(db, tenant, "DEFAULT")                      # výchozí šablona tenantu (aby job proběhl)
    assigned, versions = _template(db, tenant, "ASSIGNED")
    product, device = _product(db, tenant), _device(db, tenant)

    resp = _assign(device, product, _headers(tenant, admin_user), template_id=str(assigned.id))

    assert resp.status_code == 200, resp.text
    db.refresh(device)
    assert device.assigned_template_id == assigned.id and device.assigned_product_id == product.id
    assert db.query(ESLAssignment).filter(ESLAssignment.esl_device_id == device.id).one().template_id == assigned.id
    render = _latest_render(db, device)
    assert render.template_version_id == versions[1].id and "ASSIGNED-v1" in _texts(render)


def test_cross_tenant_template_is_rejected_with_safe_404_and_device_is_unchanged(db, tenant, admin_user):
    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN-SECRET")
    product, device = _product(db, tenant), _device(db, tenant)

    resp = _assign(device, product, _headers(tenant, admin_user), template_id=str(foreign.id))

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Šablona nenalezena"}
    assert "FOREIGN-SECRET" not in resp.text and str(foreign.id) not in resp.text
    _assert_device_untouched(db, device)


def test_nonexistent_template_gives_exactly_the_same_response_as_cross_tenant(db, tenant, admin_user):
    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN")
    product, device = _product(db, tenant), _device(db, tenant)
    headers = _headers(tenant, admin_user)

    cross = _assign(device, product, headers, template_id=str(foreign.id))
    missing = _assign(device, product, headers, template_id=str(uuid.uuid4()))

    assert (missing.status_code, missing.json()) == (cross.status_code, cross.json()) == (404, {"detail": "Šablona nenalezena"})
    _assert_device_untouched(db, device)


def test_inactive_same_tenant_template_is_rejected(db, tenant, admin_user):
    inactive, _ = _template(db, tenant, "INACTIVE", active=False)
    product, device = _product(db, tenant), _device(db, tenant)

    resp = _assign(device, product, _headers(tenant, admin_user), template_id=str(inactive.id))

    assert resp.status_code == 400
    assert resp.json() == {"detail": "Šablona není aktivní"}
    _assert_device_untouched(db, device)


def test_invalid_template_id_is_a_controlled_422_not_a_500(db, tenant, admin_user):
    product, device = _product(db, tenant), _device(db, tenant)
    headers = _headers(tenant, admin_user)

    for bad in ("not-a-uuid", 12345, "123e4567-e89b-12d3-a456"):
        resp = _assign(device, product, headers, template_id=bad)
        assert resp.status_code == 422, (bad, resp.text)
    _assert_device_untouched(db, device)


def test_blank_template_id_still_means_not_supplied(db, tenant, admin_user):
    _template(db, tenant, "DEFAULT")
    product, device = _product(db, tenant), _device(db, tenant)

    resp = _assign(device, product, _headers(tenant, admin_user), template_id="")

    assert resp.status_code == 200, resp.text
    db.refresh(device)
    assert device.assigned_template_id is None and device.assigned_product_id == product.id


def test_assign_without_template_id_is_unchanged(db, tenant, admin_user):
    _template(db, tenant, "DEFAULT")
    product, device = _product(db, tenant), _device(db, tenant)

    resp = _assign(device, product, _headers(tenant, admin_user))

    assert resp.status_code == 200, resp.text
    db.refresh(device)
    assert device.assigned_template_id is None


# --- process_job_item -------------------------------------------------------------------------------

def test_valid_assigned_template_uses_its_highest_published_version(db, tenant):
    _template(db, tenant, "DEFAULT")
    assigned, _ = _template(db, tenant, "ASSIGNED", versions=((1, True), (2, True), (3, False)))
    product = _product(db, tenant)
    device = _device(db, tenant, product, assigned)

    item = _process(db, tenant, device)

    texts = _texts(_latest_render(db, device))
    assert item.status == JobStatus.SUCCESS
    assert "ASSIGNED-v2" in texts and "ASSIGNED-v3" not in texts and "ASSIGNED-v1" not in texts
    assert not any(t.startswith("DEFAULT") for t in texts)


def test_cross_tenant_assigned_template_is_never_rendered_even_without_own_default(db, tenant):
    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN")
    product = _product(db, tenant)
    device = _device(db, tenant, product, foreign)        # nekonzistentní data (FK to dovolí)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None              # nic se nevykreslilo
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert "nemá přiřazenou šablonu" in item.last_error


def test_cross_tenant_assigned_template_falls_back_to_own_default_template(db, tenant):
    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN")
    own_default, own_versions = _template(db, tenant, "OWN-DEFAULT", role=TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product, foreign)

    item = _process(db, tenant, device)

    render = _latest_render(db, device)
    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == own_versions[1].id
    assert "OWN-DEFAULT-v1" in _texts(render) and not any(t.startswith("FOREIGN") for t in _texts(render))


def test_inactive_assigned_template_falls_back_to_own_default_template(db, tenant):
    _, default_versions = _template(db, tenant, "OWN-DEFAULT", role=TemplateRole.BASIC.value)
    inactive, _ = _template(db, tenant, "INACTIVE", active=False)
    product = _product(db, tenant)
    device = _device(db, tenant, product, inactive)

    item = _process(db, tenant, device)

    render = _latest_render(db, device)
    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == default_versions[1].id
    assert not any(t.startswith("INACTIVE") for t in _texts(render))


def test_assigned_template_without_published_version_falls_back_as_before(db, tenant):
    _, default_versions = _template(db, tenant, "OWN-DEFAULT", role=TemplateRole.BASIC.value)
    draft_only, _ = _template(db, tenant, "DRAFT-ONLY", versions=((1, False),))
    product = _product(db, tenant)
    device = _device(db, tenant, product, draft_only)

    item = _process(db, tenant, device)

    render = _latest_render(db, device)
    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == default_versions[1].id


def test_null_assigned_template_still_uses_default_template(db, tenant):
    _, default_versions = _template(db, tenant, "OWN-DEFAULT", role=TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert _latest_render(db, device).template_version_id == default_versions[1].id


def test_default_fallback_never_uses_another_tenants_template(db, tenant):
    other = _other_tenant(db)
    _template(db, other, "FOREIGN-DEFAULT")               # cizí tenant MÁ výchozí šablonu, tento ne
    product = _product(db, tenant)
    device = _device(db, tenant, product)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)


def test_job_never_processes_a_device_of_another_tenant(db, tenant):
    other = _other_tenant(db)
    _template(db, tenant, "DEFAULT")
    foreign_product = _product(db, other)
    foreign_template, _ = _template(db, other, "FOREIGN")
    foreign_device = _device(db, other, foreign_product, foreign_template)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[foreign_device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)

    db.refresh(item)
    db.refresh(foreign_device)
    assert item.status == JobStatus.FAILED and "nepatří do tenantu jobu" in item.last_error
    assert _latest_render(db, foreign_device) is None
    assert foreign_device.desired_price is None
