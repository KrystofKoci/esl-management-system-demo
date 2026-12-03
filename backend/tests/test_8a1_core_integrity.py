"""
8A-1 — Core integrity před hardware rolloutem.

1) POST /api/esl: neznámý adapter_type se odmítne (422) PŘED persistencí — žádné
   zařízení, žádný ESL_CREATED audit, žádný update job, žádný Redis/simulator stav.
   Dřív: commit zařízení -> get_adapter() ValueError -> 500 + osiřelý řádek v DB.
2) Valid simulator / duplicate hardware_id / schema validace: kontrakt beze změny.
3) G2: clone kampaně, kterou store-scoped uživatel nesmí vidět, vrací stejné 404 jako
   neexistující kampaň (dřív 403 = existence oracle).

Spouštění: `docker compose exec backend python -m pytest tests/test_8a1_core_integrity.py -v`
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from app.adapters.esl import registry
from app.main import app
from app.models.audit import AuditAction, AuditLog, SystemEvent
from app.models.auth import RoleName
from app.models.campaign import PromotionCampaign
from app.models.esl import ESLDevice, ESLUpdateJob, ESLUpdateJobItem
from app.models.store import Store
from app.models.tenant import Tenant
from test_campaign_api import BASE, _create, _login, _token, brno_manager, other_tenant_world, world  # noqa: F401
from test_campaign_api import _auth as _campaign_auth
from test_recovery_2 import _auth, _user

# raise_server_exceptions=False: neošetřená výjimka se projeví jako HTTP 500 (jako v provozu),
# ne jako výjimka v testu — test tak přímo ověřuje "není 500".
client = TestClient(app, raise_server_exceptions=False)


def _hw() -> str:
    return f"8A1-{uuid.uuid4().hex[:10]}"


def _redis_state(hardware_id: str):
    """Stav virtuálního zařízení v Redis (8A-2B-3: pod klíčem connection, dohledaný přes index simulátoru)."""
    return registry.get_adapter("simulator")._load(hardware_id)


def _redis_has(hardware_id: str) -> bool:
    return _redis_state(hardware_id) is not None


def _snapshot(db, tenant_id) -> dict:
    db.expire_all()
    return {
        "devices": db.query(ESLDevice).filter(ESLDevice.tenant_id == tenant_id).count(),
        "audit": db.query(AuditLog).filter(AuditLog.tenant_id == tenant_id).count(),
        "events": db.query(SystemEvent).filter(SystemEvent.tenant_id == tenant_id).count(),
        "jobs": db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant_id).count(),
        "items": db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.tenant_id == tenant_id).count(),
    }


def _created_audits(db, device_id) -> int:
    return db.query(AuditLog).filter(
        AuditLog.entity_id == str(device_id), AuditLog.action == AuditAction.ESL_CREATED,
    ).count()


@pytest.fixture()
def esl_world(db, tenant, store):
    foreign = Store(tenant_id=tenant.id, name="8A1 Foreign", city="Brno")
    db.add(foreign)
    db.commit()
    return {
        "tenant": tenant, "store": store, "foreign": foreign,
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "manager": _user(db, tenant, RoleName.STORE_MANAGER, [store]),
    }


# =====================================================================================
# 1) Neznámý adapter_type
# =====================================================================================

@pytest.mark.parametrize("adapter_type", ["no-such-adapter", "minew", ""])
def test_unknown_adapter_rejected_before_persistence(db, esl_world, adapter_type):
    tenant, hw = esl_world["tenant"], _hw()
    before = _snapshot(db, tenant.id)

    resp = client.post(
        "/api/esl", json={"hardware_id": hw, "adapter_type": adapter_type, "store_id": str(esl_world["store"].id)},
        headers=_auth(esl_world["admin"]),
    )

    assert resp.status_code == 422, resp.text
    assert resp.json() == {"detail": "Nepodporovaný adapter_type"}
    assert _snapshot(db, tenant.id) == before  # žádné zařízení / audit / event / job / item
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 0
    assert not _redis_has(hw)

    # hardware_id není blokovaný osiřelým řádkem — oprava adapter_type projde napoprvé.
    retry = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(esl_world["store"].id)},
                        headers=_auth(esl_world["admin"]))
    assert retry.status_code == 201, retry.text


def test_unknown_adapter_store_scope_still_checked_first(db, esl_world):
    """Autorizace zůstává před validací adaptéru: cizí prodejna = 403 jako dřív, nic nevznikne."""
    hw = _hw()
    resp = client.post(
        "/api/esl", json={"hardware_id": hw, "adapter_type": "no-such-adapter", "store_id": str(esl_world["foreign"].id)},
        headers=_auth(esl_world["manager"]),
    )
    assert resp.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 0
    assert not _redis_has(hw)


def test_adapter_lookup_is_side_effect_free():
    """Validace adaptéru = čtení z registry: nic nezaregistruje, nic nezkonstruuje, nesáhne na Redis."""
    hw = _hw()
    adapters_before = dict(registry._ADAPTERS)
    with pytest.raises(ValueError):
        registry.get_adapter("no-such-adapter")
    assert registry.get_adapter("simulator") is adapters_before["simulator"]  # sdílená instance, žádná konstrukce
    assert registry._ADAPTERS == adapters_before
    assert not _redis_has(hw)


# =====================================================================================
# 2) Valid simulator / duplicate hardware_id / další validační chyba
# =====================================================================================

def test_valid_simulator_registration_contract(db, esl_world):
    tenant, store, hw = esl_world["tenant"], esl_world["store"], _hw()
    before = _snapshot(db, tenant.id)

    resp = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(store.id)}, headers=_auth(esl_world["manager"]))

    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["hardware_id"] == hw and body["adapter_type"] == "simulator" and body["store_id"] == str(store.id)
    rows = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).all()
    assert len(rows) == 1
    assert rows[0].tenant_id == tenant.id and rows[0].store_id == store.id
    assert _created_audits(db, rows[0].id) == 1
    after = _snapshot(db, tenant.id)
    assert after["devices"] == before["devices"] + 1
    assert after["audit"] == before["audit"] + 1
    assert (after["events"], after["jobs"], after["items"]) == (before["events"], before["jobs"], before["items"])
    assert _redis_has(hw)  # simulator connect() = virtuální zařízení v Redis (současný kontrakt)


def test_duplicate_hardware_id_keeps_409_without_side_effects(db, esl_world):
    tenant, store, hw = esl_world["tenant"], esl_world["store"], _hw()
    first = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(store.id)}, headers=_auth(esl_world["admin"]))
    assert first.status_code == 201
    device_id = first.json()["id"]
    redis_state = _redis_state(hw)
    assert redis_state is not None
    before = _snapshot(db, tenant.id)

    dup = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(store.id)}, headers=_auth(esl_world["admin"]))

    assert dup.status_code == 409
    assert dup.json() == {"detail": "Zařízení s tímto hardware_id už existuje"}
    assert _snapshot(db, tenant.id) == before
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 1
    assert _created_audits(db, device_id) == 1
    assert _redis_state(hw) == redis_state


def test_duplicate_hardware_id_from_other_tenant_does_not_touch_owner(db, esl_world):
    hw = _hw()
    first = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(esl_world["store"].id)},
                        headers=_auth(esl_world["admin"]))
    assert first.status_code == 201
    other = Tenant(name="8A1 Other", slug=f"8a1-other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    other_admin = _user(db, other, RoleName.TENANT_ADMIN)
    other_before = _snapshot(db, other.id)

    dup = client.post("/api/esl", json={"hardware_id": hw}, headers=_auth(other_admin))

    assert dup.status_code == 409
    assert _snapshot(db, other.id) == other_before
    rows = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).all()
    assert len(rows) == 1 and rows[0].tenant_id == esl_world["tenant"].id


def test_schema_validation_failure_has_no_side_effects(db, esl_world):
    tenant, hw = esl_world["tenant"], _hw()
    before = _snapshot(db, tenant.id)
    resp = client.post("/api/esl", json={"hardware_id": hw, "display_width": 1, "store_id": str(esl_world["store"].id)},
                       headers=_auth(esl_world["admin"]))
    assert resp.status_code == 422
    assert _snapshot(db, tenant.id) == before
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 0
    assert not _redis_has(hw)


# =====================================================================================
# 3) G2 — clone kampaně mimo view scope není existence oracle
# =====================================================================================

def _campaign_count(db, tenant_id) -> int:
    db.expire_all()
    return db.query(PromotionCampaign).filter(PromotionCampaign.tenant_id == tenant_id).count()


def test_g2_clone_invisible_campaign_is_indistinguishable_from_nonexistent(db, world, brno_manager):
    admin_h = _campaign_auth(_token(world, RoleName.TENANT_ADMIN))
    kladno_h = _campaign_auth(_token(world, RoleName.STORE_MANAGER))
    brno_only = _create(admin_h, name="Brno only", stores=[str(world["brno"].id)]).json()
    others_storeless = _create(_campaign_auth(_login(world["tenant"].slug, brno_manager.email)),
                               name="Brno storeless", stores=[]).json()
    count_before = _campaign_count(db, world["tenant"].id)

    nonexistent = client.post(f"{BASE}/{uuid.uuid4()}/clone", json={}, headers=kladno_h)
    assert nonexistent.status_code == 404
    for campaign in (brno_only, others_storeless):
        resp = client.post(f"{BASE}/{campaign['id']}/clone", json={}, headers=kladno_h)
        assert resp.status_code == 404, resp.text
        assert resp.json() == nonexistent.json()
    assert _campaign_count(db, world["tenant"].id) == count_before


def test_g2_clone_semantics_preserved_for_visible_and_admin(db, world):
    admin_h = _campaign_auth(_token(world, RoleName.TENANT_ADMIN))
    super_h = _campaign_auth(_token(world, RoleName.SUPER_ADMIN))
    kladno_h = _campaign_auth(_token(world, RoleName.STORE_MANAGER))
    mixed = _create(admin_h, name="Mixed", stores=[str(world["kladno"].id), str(world["brno"].id)]).json()
    brno_only = _create(admin_h, name="Brno only", stores=[str(world["brno"].id)]).json()
    kladno_only = _create(admin_h, name="Kladno only", stores=[str(world["kladno"].id)]).json()
    own_storeless = _create(kladno_h, name="Own storeless", stores=[]).json()

    # viditelná, ale ne mutovatelná (mixed) -> 403 beze změny
    assert client.post(f"{BASE}/{mixed['id']}/clone", json={}, headers=kladno_h).status_code == 403
    # in-scope a vlastní storeless draft -> 201 beze změny
    assert client.post(f"{BASE}/{kladno_only['id']}/clone", json={}, headers=kladno_h).status_code == 201
    assert client.post(f"{BASE}/{own_storeless['id']}/clone", json={}, headers=kladno_h).status_code == 201
    # TENANT_ADMIN / SUPER_ADMIN tenant-wide -> 201 beze změny
    assert client.post(f"{BASE}/{brno_only['id']}/clone", json={}, headers=admin_h).status_code == 201
    assert client.post(f"{BASE}/{mixed['id']}/clone", json={}, headers=super_h).status_code == 201


def test_g2_clone_cross_tenant_still_404(db, world, other_tenant_world):
    other_admin_h = _campaign_auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    admin_h = _campaign_auth(_token(world, RoleName.TENANT_ADMIN))
    campaign = _create(admin_h, name="Tenant A", stores=[str(world["kladno"].id)]).json()
    assert client.post(f"{BASE}/{campaign['id']}/clone", json={}, headers=other_admin_h).status_code == 404
