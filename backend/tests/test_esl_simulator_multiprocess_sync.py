"""
Regresní test pro nahlášený bug: potvrzené IN_SYNC zařízení se samo od sebe
vrátilo na sync_status = UNKNOWN po "nějaké další aktivitě" (typicky
pravidelný celery_worker poll_device_states), i když:
  - desired_price == actual_price,
  - Redis stále obsahuje confirmed_price odpovídající poslednímu update,
  - zařízení je online.

ROOT CAUSE (viz app/adapters/esl/simulator.py, komentář u `_get_or_create`/`_load`):
`backend`, `celery_worker` a `celery_beat` běží jako samostatné procesy (viz
docker-compose.yml), každý se svou VLASTNÍ instancí `SimulatorAdapter`, tedy
vlastním, procesu-lokálním `self._devices`. Původní implementace čtení stavu
kontrolovala nejdřív tuto lokální cache a Redis (sdílený zdroj pravdy mezi
procesy) až jako druhý krok. Jakmile si tedy jeden proces jednou zařízení
načetl/založil, už nikdy znovu nezkontroloval Redis — i když jiný proces
mezitím zapsal novější `confirmed_price`. Při dalším readbacku pak vracel
navždy stejný, čím dál starší snapshot a `confirm_device_state()` na jeho
základě přepsal už jednou potvrzený `sync_status` zpět na UNKNOWN.

Tento test simuluje dva takové procesy jako dvě nezávislé instance
`SimulatorAdapter` sdílející stejný Redis (přesně jako ve skutečném nasazení)
a ověřuje, že readback stavu z "druhého procesu" (celery_worker) nevrátí
sync_status zpět na UNKNOWN jen proto, že jeho lokální cache byla založena
DŘÍVE, než proces "backend" zařízení naposledy aktualizoval.
"""
import uuid

from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, SyncStatus
from app.models.product import Product
from app.services.esl_update_service import create_update_job, process_update_job, confirm_device_state
from app.adapters.esl.simulator import SimulatorAdapter
from app.adapters.esl.registry import register_adapter, get_adapter


def _make_device_with_product(db: Session, tenant, hw_id: str, price: float):
    product = Product(tenant_id=tenant.id, name="Redis Sync Test Product", base_price=price, currency="CZK")
    db.add(product)

    template = ESLTemplate(tenant_id=tenant.id, name="Basic", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(product)
    db.refresh(template)

    version = ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[
            {"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default",
             "size": 18, "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
        ],
    )
    db.add(version)
    db.commit()

    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def test_sync_status_does_not_revert_to_unknown_when_another_process_polls(db: Session, tenant, admin_user):
    hw_id = f"SIM-RACE-{uuid.uuid4().hex[:8]}"
    original_adapter = get_adapter("simulator")

    adapter_backend = SimulatorAdapter()       # simuluje proces `backend` (uvicorn)
    adapter_celery_worker = SimulatorAdapter()  # simuluje proces `celery_worker`

    try:
        product, device = _make_device_with_product(db, tenant, hw_id, price=66.66)

        # 1) `celery_worker` se na zařízení podívá JEŠTĚ PŘED prvním update_display
        #    (typicky časný poll_device_states) a natrvalo si ho nafixuje do své
        #    vlastní lokální cache s confirmed_price=None.
        register_adapter("simulator", adapter_celery_worker)
        adapter_celery_worker.connect(hw_id, {})
        assert adapter_celery_worker.get_virtual_display(hw_id)["confirmed_price"] is None

        # 2) `backend` provede běžný update workflow — update_display + confirm_device_state
        #    v rámci JEDNOHO requestu, přes VLASTNÍ instanci adapteru.
        register_adapter("simulator", adapter_backend)
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        result_job = process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)

        assert result_job.status.value == "SUCCESS"
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == 66.66

        # 3) `celery_worker` provede svůj periodický readback stejného zařízení
        #    (přesně jako worker.poll_device_states -> confirm_device_state).
        #    Bez opravy by adapter_celery_worker vrátil svou starou lokální cache
        #    (confirmed_price=None) a přepsal by sync_status zpět na UNKNOWN,
        #    přestože Redis (a DB) mezitím správně obsahuje 66.66.
        register_adapter("simulator", adapter_celery_worker)
        confirm_device_state(db, device, user_id=admin_user.id)
        db.commit()
        db.refresh(device)

        assert device.sync_status == SyncStatus.IN_SYNC, (
            f"sync_status se vrátil na {device.sync_status} po readbacku z jiného procesu "
            "(celery_worker) — in-memory cache SimulatorAdapter zastínila novější stav v Redis."
        )
        assert device.actual_price == 66.66
    finally:
        register_adapter("simulator", original_adapter)
