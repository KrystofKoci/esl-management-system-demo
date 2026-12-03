"""
Regresní testy pro GET /api/esl/templates/{template_id} (P0: editor šablon
otevíral existující šablonu s elements=[] a následný publish přepsal
publikovanou verzi prázdným obsahem).

Kontrakt endpointu (viz esl.py::get_template):
  - vrací metadata šablony + `elements` JEDNÉ verze,
  - verze = nejvyšší PUBLIKOVANÁ; pokud žádná není, nejvyšší existující (koncept);
    pokud šablona nemá žádnou verzi, `version`/`is_published` = null a `elements` = [],
  - šablona jiného tenantu = 404 (stejně jako POST /templates/{id}/versions).

TEST A: publikovaná verze -> přesně její elements.
TEST B: tenant isolation -> 404, žádný únik obsahu.
TEST C: šablona bez verze -> elements=[], version=null.
TEST D: starší published + novější nepublikovaný koncept -> vrací PUBLISHED.
TEST E: bez publikované verze -> vrací nejvyšší koncept.
TEST F: round-trip POST /versions -> GET vrací totéž, co editor uložil.
"""
import uuid

from fastapi.testclient import TestClient

from app.core.security import hash_password
from app.main import app
from app.models.auth import Role, RoleName, User
from app.models.esl import ESLTemplate, ESLTemplateVersion, TemplateRole
from app.models.tenant import Tenant

client = TestClient(app)


def _element(type_: str, x: int, binding: str | None = None, static_text: str | None = None) -> dict:
    return {
        "type": type_, "x": x, "y": 10, "width": 100, "height": 20,
        "font": "default", "size": 12, "alignment": "left",
        "data_binding": binding, "visibility_condition": None, "static_text": static_text,
    }


def _headers(tenant, user, password: str = "test1234") -> dict:
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant.slug, "email": user.email, "password": password})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


def _template(db, tenant, name: str = "Detail test") -> ESLTemplate:
    t = ESLTemplate(tenant_id=tenant.id, name=name, display_width=250, display_height=122)
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _version(db, template, version: int, elements: list, published: bool) -> ESLTemplateVersion:
    v = ESLTemplateVersion(
        tenant_id=template.tenant_id, template_id=template.id, version=version,
        elements=elements, is_published=published,
    )
    db.add(v)
    db.commit()
    db.refresh(v)
    return v


# --- TEST A -----------------------------------------------------------------

def test_detail_returns_exact_elements_of_published_version(db, tenant, admin_user):
    t = _template(db, tenant)
    elements = [_element("PRODUCT_NAME", 8, binding="PRODUCT_NAME"), _element("PRICE", 40, binding="PRICE")]
    _version(db, t, 1, elements, published=True)

    resp = client.get(f"/api/esl/templates/{t.id}", headers=_headers(tenant, admin_user))

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["elements"] == elements
    assert body["id"] == str(t.id)
    assert body["name"] == "Detail test"
    assert (body["display_width"], body["display_height"]) == (250, 122)
    assert body["version"] == 1
    assert body["is_published"] is True


# --- TEST B -----------------------------------------------------------------

def test_detail_of_other_tenants_template_is_404_and_leaks_nothing(db, tenant, admin_user):
    t = _template(db, tenant, name="Tenant A tajná šablona")
    _version(db, t, 1, [_element("TEXT", 8, static_text="TAJNE-A")], published=True)

    other = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    db.refresh(other)
    role = Role(tenant_id=other.id, name=RoleName.TENANT_ADMIN.value)
    db.add(role)
    db.commit()
    db.refresh(role)
    user_b = User(
        tenant_id=other.id, email="admin-b@test.local", hashed_password=hash_password("test1234"),
        full_name="Admin B", role_id=role.id, is_active=True,
    )
    db.add(user_b)
    db.commit()
    db.refresh(user_b)

    resp = client.get(f"/api/esl/templates/{t.id}", headers=_headers(other, user_b))

    assert resp.status_code == 404
    assert "TAJNE-A" not in resp.text
    assert "Tenant A tajná šablona" not in resp.text

    # kontrola, že vlastník ji nadále vidí (test by jinak prošel i kvůli rozbité routě)
    assert client.get(f"/api/esl/templates/{t.id}", headers=_headers(tenant, admin_user)).status_code == 200


def test_detail_of_unknown_template_is_404(db, tenant, admin_user):
    resp = client.get(f"/api/esl/templates/{uuid.uuid4()}", headers=_headers(tenant, admin_user))
    assert resp.status_code == 404


# --- TEST C -----------------------------------------------------------------

def test_detail_of_template_without_version_returns_empty_elements(db, tenant, admin_user):
    t = _template(db, tenant)

    resp = client.get(f"/api/esl/templates/{t.id}", headers=_headers(tenant, admin_user))

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["elements"] == []
    assert body["version"] is None
    assert body["is_published"] is None
    assert body["name"] == "Detail test"


# --- TEST D -----------------------------------------------------------------

def test_detail_prefers_published_version_over_newer_unpublished_draft(db, tenant, admin_user):
    t = _template(db, tenant)
    published_elements = [_element("PRICE", 8, binding="PRICE")]
    draft_elements = [_element("TEXT", 8, static_text="koncept"), _element("DATE", 50, binding="DATE")]
    _version(db, t, 1, published_elements, published=True)
    _version(db, t, 2, draft_elements, published=False)

    body = client.get(f"/api/esl/templates/{t.id}", headers=_headers(tenant, admin_user)).json()

    # Explicitní kontrakt: editor otevírá PUBLIKOVANOU verzi (to, co reálně
    # renderují ESL), ne novější koncept.
    assert body["version"] == 1
    assert body["is_published"] is True
    assert body["elements"] == published_elements


# --- TEST E -----------------------------------------------------------------

def test_detail_falls_back_to_latest_version_when_nothing_is_published(db, tenant, admin_user):
    t = _template(db, tenant)
    _version(db, t, 1, [_element("TEXT", 8, static_text="v1")], published=False)
    latest = [_element("TEXT", 8, static_text="v2")]
    _version(db, t, 2, latest, published=False)

    body = client.get(f"/api/esl/templates/{t.id}", headers=_headers(tenant, admin_user)).json()

    assert body["version"] == 2
    assert body["is_published"] is False
    assert body["elements"] == latest


# --- TEST F -----------------------------------------------------------------

def test_editor_round_trip_save_then_open_returns_saved_elements(db, tenant, admin_user):
    t = _template(db, tenant)
    headers = _headers(tenant, admin_user)
    # Payload ve tvaru, v jakém ho posílá frontend (bez klientského `id`).
    elements = [_element("PRODUCT_NAME", 8, binding="PRODUCT_NAME"), _element("QR", 200)]

    saved = client.post(f"/api/esl/templates/{t.id}/versions", json={"elements": elements, "publish": True}, headers=headers)
    assert saved.status_code == 201, saved.text

    body = client.get(f"/api/esl/templates/{t.id}", headers=headers).json()
    assert body["version"] == saved.json()["version"]
    assert body["elements"] == elements


def test_templates_list_route_is_not_shadowed_by_detail_route(db, tenant, admin_user):
    t = _template(db, tenant)

    resp = client.get("/api/esl/templates/list", headers=_headers(tenant, admin_user))

    assert resp.status_code == 200, resp.text
    assert str(t.id) in {row["id"] for row in resp.json()}


# --- PROMO-3A6A: /templates/list rozšíření o role/is_active/has_published_version ---

def test_templates_list_original_fields_unchanged(db, tenant, admin_user):
    """Aditivní rozšíření (zadání PROMO-3A6A bod 3): existující 4 pole musí zůstat beze změny."""
    t = _template(db, tenant)

    row = client.get("/api/esl/templates/list", headers=_headers(tenant, admin_user)).json()[0]

    assert row["id"] == str(t.id)
    assert row["name"] == t.name
    assert row["display_width"] == 250
    assert row["display_height"] == 122


def test_templates_list_includes_role_active_and_published_state(db, tenant, admin_user):
    t = ESLTemplate(
        tenant_id=tenant.id, name="Akční šablona X", display_width=296, display_height=128,
        is_active=True, role=TemplateRole.PROMO.value,
    )
    db.add(t)
    db.commit()
    db.refresh(t)
    _version(db, t, 1, [_element("PRICE", 8, binding="PRICE")], published=True)

    row = next(r for r in client.get("/api/esl/templates/list", headers=_headers(tenant, admin_user)).json() if r["id"] == str(t.id))

    assert row["role"] == "PROMO"
    assert row["is_active"] is True
    assert row["has_published_version"] is True


def test_templates_list_reports_no_published_version_for_draft_only_template(db, tenant, admin_user):
    t = _template(db, tenant, name="Jen koncept")
    _version(db, t, 1, [_element("TEXT", 8, static_text="draft")], published=False)

    row = next(r for r in client.get("/api/esl/templates/list", headers=_headers(tenant, admin_user)).json() if r["id"] == str(t.id))

    assert row["has_published_version"] is False
    assert row["role"] == TemplateRole.CUSTOM.value  # výchozí role bez explicitního nastavení


def test_templates_list_reports_no_published_version_when_template_has_no_version_at_all(db, tenant, admin_user):
    t = _template(db, tenant, name="Bez verze")

    row = next(r for r in client.get("/api/esl/templates/list", headers=_headers(tenant, admin_user)).json() if r["id"] == str(t.id))

    assert row["has_published_version"] is False
