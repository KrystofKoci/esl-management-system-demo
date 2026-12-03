"""
SEC-SIM-1: ESL simulator controls (vývojové/testovací nástroje, NE produkční feature).

Router se v `app/main.py` registruje JEN když `simulator_controls_enabled()`
(ENVIRONMENT v allowlistu development/test/e2e) — v production cesty vůbec
neexistují (404). Každý endpoint navíc projde politikou v app/services/simulator_access.py:
prostředí -> tenant (404) -> ESL_UPDATE (403, jen mutace) -> store scope vč. storeless pravidla
(403) -> simulovaná connection (409) — teprve pak se sáhne do Redis simulátoru.

8A-2B-3: stav simulátoru je adresovaný connection zařízení (ne jen hardware_id) a přibyly
poruchy na úrovni prodejny a gateway + poruchy aktualizací (timeout, rate limit, zpožděné
potvrzení, neshoda readbacku). Jsou to poruchy SIMULÁTORU pro testování: nezapisují audit,
události ani health historii gateway a nejsou to produkční Store/Gateway API.
"""
import base64
import time
import uuid
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from app.adapters.esl import simulator_callbacks
from app.core.deps import CurrentUser, get_current_user
from app.db.session import get_db
from app.hardware.compat import adapter_key_of
from app.hardware.registry import get_registered_adapter
from app.hardware.secrets import SecretResolutionError, get_secret_resolver
from app.hardware.simulator_topology import SIMULATOR_ADAPTER_KEY
from app.models.esl import ESLDevice, ESLRender, ESLStatus
from app.models.hardware import ESLProviderConnection
from app.models.rendered_artifact import RenderedArtifact
from app.services import hardware_operation_service as hw_ops
from app.services import inbox_service
from app.services.simulator_access import load_simulator_device, load_simulator_gateway, load_simulator_store

router = APIRouter(prefix="/api/esl", tags=["esl-simulator"])


def _simulator(device: ESLDevice | None = None):
    return get_registered_adapter(adapter_key_of(device) if device is not None else SIMULATOR_ADAPTER_KEY)


@router.get("/{device_id}/simulator")
def get_simulator_view(device_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Virtuální displej simulátoru (spec bod 16) — read-only, bez ESL_UPDATE."""
    d = load_simulator_device(db, current, device_id, mutate=False)
    simulator = _simulator(d)
    display = simulator.get_virtual_display(
        d.hardware_id, connection_id=d.provider_connection_id, store_id=d.store_id, gateway_id=d.gateway_id,
    )
    if display is not None:
        # 8A-SCALE-1G: simulátor obraz nedrží (jen checksum wire bajtů = content_hash artefaktu). Obraz pro náhled
        # se dohledá v DB; u simulátoru je wire payload bajtově kanonický render.
        display["confirmed_image_base64"] = _artifact_image(db, d, display.get("confirmed_checksum"))
        # 8A-2B-5: adaptér cenu nezná (posílá se mu jen obsah). Popisek ceny pro vývojářský náhled se
        # dohledá v historii renderů podle OBSAHU, který displej drží — o synchronizaci nerozhoduje.
        pending = simulator.get_pending_checksum(d.hardware_id, connection_id=d.provider_connection_id)
        for key, checksum in (("confirmed_price", display.get("confirmed_checksum")), ("pending_price", pending)):
            if display[key] is None:
                display[key] = _rendered_price(db, d, checksum)
    return {"hardware_id": d.hardware_id, "display": display}


def _artifact_image(db: Session, device: ESLDevice, checksum: str | None) -> str | None:
    if not checksum:
        return None
    from app.services.artifact_service import ArtifactUnavailable, read_bytes

    row = (db.query(RenderedArtifact.storage_uri, RenderedArtifact.data)
           .filter(RenderedArtifact.tenant_id == device.tenant_id, RenderedArtifact.kind.in_(("WIRE", "CANONICAL")),
                   RenderedArtifact.content_hash == checksum)
           .order_by(RenderedArtifact.kind.desc()).first())
    if row is None:
        return None
    try:
        return base64.b64encode(read_bytes(row.storage_uri, row.data)).decode("ascii")
    except ArtifactUnavailable:
        return None


def _rendered_price(db: Session, device: ESLDevice, checksum: str | None) -> float | None:
    if not checksum:
        return None
    # 8A-2B-10: nové rendery obraz neukládají — displej drží wire artefakt, který je u simulátoru bajtově
    # kanonický render; dohledá se podle content_hash. Historické rendery (obraz v esl_renders.image_base64) se
    # porovnají přes sha256 uloženého obrazu — jen rendery tohoto zařízení.
    artifacts = select(RenderedArtifact.id).where(
        RenderedArtifact.tenant_id == device.tenant_id, RenderedArtifact.kind == "CANONICAL",
        RenderedArtifact.content_hash == checksum,
    )
    snapshot = (
        db.query(ESLRender.rendered_data)
        .filter(ESLRender.tenant_id == device.tenant_id, ESLRender.esl_device_id == device.id,
                or_(ESLRender.canonical_artifact_id.in_(artifacts),
                    func.encode(func.sha256(func.decode(ESLRender.image_base64, "base64")), "hex") == checksum))
        .order_by(ESLRender.created_at.desc())
        .limit(1)
        .scalar()
    )
    try:
        return float((snapshot or {})["effective_price"])
    except (KeyError, TypeError, ValueError):
        return None


@router.post("/{device_id}/simulate-offline")
def simulate_offline(device_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Simulace výpadku ESL (spec bod 47, kritérium 17)."""
    d = load_simulator_device(db, current, device_id, mutate=True)
    _simulator(d).set_online(d.hardware_id, False, connection_id=d.provider_connection_id)
    d.status = ESLStatus.OFFLINE
    db.commit()
    return {"detail": "Zařízení nastaveno jako offline"}


@router.post("/{device_id}/simulate-online")
def simulate_online(device_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    d = load_simulator_device(db, current, device_id, mutate=True)
    _simulator(d).set_online(d.hardware_id, True, connection_id=d.provider_connection_id)
    d.status = ESLStatus.ONLINE
    db.commit()
    return {"detail": "Zařízení nastaveno jako online"}


@router.post("/{device_id}/simulate-low-battery")
def simulate_low_battery(
    device_id: uuid.UUID, percentage: int = 8, db: Session = Depends(get_db),
    current: CurrentUser = Depends(get_current_user),
):
    """Simulace nízké baterie (spec bod 4)."""
    d = load_simulator_device(db, current, device_id, mutate=True)
    _simulator(d).set_battery(d.hardware_id, percentage, connection_id=d.provider_connection_id)
    return {"detail": f"Baterie nastavena na {percentage} %"}


@router.post("/{device_id}/simulate-update-failure")
def simulate_update_failure(
    device_id: uuid.UUID, count: int = 1, always: bool = False,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    Řízená failure injection (spec bod 4): `count` příštích aktualizací selže dočasně
    (pak se zařízení samo vrátí do normálu); `always=true` = trvalé odmítnutí do
    `/simulate-update-recovery`. Ovlivňuje JEN odpověď simulátoru, ne business logiku.
    """
    d = load_simulator_device(db, current, device_id, mutate=True)
    adapter = _simulator(d)
    if always:
        adapter.set_always_fail(d.hardware_id, True, connection_id=d.provider_connection_id)
        return {"detail": "Zařízení bude trvale odmítat aktualizace, dokud nezavoláte /simulate-update-recovery"}
    adapter.set_fail_next_n_updates(d.hardware_id, count, connection_id=d.provider_connection_id)
    return {"detail": f"Příštích {count} aktualizací tohoto zařízení selže"}


@router.post("/{device_id}/simulate-fault")
def simulate_fault(
    device_id: uuid.UUID, kind: Literal["timeout", "rate_limit", "delay", "readback_mismatch"],
    count: int = 1, applies: bool = True, retry_after: float = 30.0, seconds: float = 5.0, enabled: bool = True,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    Poruchy aktualizací (8A-2B-3), ruší je `/simulate-update-recovery`:
    - `timeout`: příštích `count` aktualizací skončí nejistým výsledkem; s `applies=true` se obsah přesto aplikuje,
    - `rate_limit`: příštích `count` aktualizací provider odmítne s `retry_after` sekund,
    - `delay`: přijatý obsah se potvrdí až po `seconds` sekundách (0 = vypnout),
    - `readback_mismatch`: zařízení potvrdí jiný obsah, než byl odeslán (`enabled`).
    """
    d = load_simulator_device(db, current, device_id, mutate=True)
    adapter, scope = _simulator(d), d.provider_connection_id
    if kind == "timeout":
        adapter.set_timeout_next_n_updates(d.hardware_id, count, applies=applies, connection_id=scope)
        return {"detail": f"Příštích {count} aktualizací skončí nejistým výsledkem (timeout)"}
    if kind == "rate_limit":
        adapter.set_rate_limit_next_n_updates(d.hardware_id, count, retry_after=retry_after, connection_id=scope)
        return {"detail": f"Příštích {count} aktualizací bude omezeno (retry_after {retry_after:g} s)"}
    if kind == "delay":
        adapter.set_confirm_delay(d.hardware_id, seconds, connection_id=scope)
        return {"detail": f"Potvrzení obsahu zpožděno o {seconds:g} s"}
    adapter.set_readback_mismatch(d.hardware_id, enabled, connection_id=scope)
    return {"detail": "Neshoda readbacku zapnuta" if enabled else "Neshoda readbacku vypnuta"}


@router.post("/{device_id}/simulate-update-recovery")
def simulate_update_recovery(device_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Zruší všechny poruchy aktualizací zařízení (odmítání, timeout, rate limit, zpoždění, neshoda)."""
    d = load_simulator_device(db, current, device_id, mutate=True)
    _simulator(d).clear_failure_injection(d.hardware_id, connection_id=d.provider_connection_id)
    return {"detail": "Zařízení vráceno do normálního režimu"}


@router.post("/{device_id}/simulate-callback")
def simulate_callback(
    device_id: uuid.UUID, fault: Literal["none", "duplicate", "reorder", "delay", "bad_signature"] = "none",
    count: int = Query(1, ge=1, le=10), delay_seconds: float = Query(0.0, ge=0, le=86400),
    outcome: Literal["ACCEPTED", "CONFIRMED", "REJECTED"] = "CONFIRMED",
    confirmation_level: Literal["PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED"] = "DISPLAY_CONFIRMED",
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    8A-2B-11: simulátor pošle do inboxu `count` callbacků pro zařízení (podepsané tajemstvím jeho connection)
    s volitelnou poruchou — duplicita, přeházené pořadí, zpoždění, špatný podpis. Události jdou STEJNÝM příjmem
    jako požadavek na `POST /api/inbox/{source}` (ověření podpisu, uložení, zveřejnění workeru). Connection bez
    tajemství (`credential_ref`) = 409.
    """
    d = load_simulator_device(db, current, device_id, mutate=True)
    connection = db.get(ESLProviderConnection, d.provider_connection_id)
    if connection is None or not connection.credential_ref:
        raise HTTPException(status_code=409, detail="Connection zařízení nemá tajemství pro podpis callbacků (credential_ref)")
    try:
        secret = get_secret_resolver().resolve(connection.credential_ref, tenant_id=connection.tenant_id).reveal()
    except SecretResolutionError:
        raise HTTPException(status_code=409, detail="Tajemství connection nelze rozřešit") from None
    operation = hw_ops.open_set_display_operation(db, d.id, lock=False)
    db.rollback()
    base = int(time.time() * 1000)
    events = [simulator_callbacks.build_event(
        d.hardware_id, sequence=base + index, outcome=outcome, confirmation_level=confirmation_level,
        provider_operation_id=operation.provider_operation_id if operation is not None else None,
        content_fingerprint=operation.desired_fingerprint if operation is not None else None,
    ) for index in range(count)]

    def post(headers: dict, body: bytes) -> tuple[int, dict]:
        received = inbox_service.receive(db, str(connection.id), headers, body)
        if received.event_id is not None:
            inbox_service.publish(received.event_id)
        return received.status_code, received.body

    deliveries = simulator_callbacks.plan(events, fault, delay_seconds=delay_seconds)
    return {"source": str(connection.id), "fault": fault, "deliveries": simulator_callbacks.deliver(post, secret, deliveries)}


# --- domény poruch nad zařízením (jen simulátor) ---------------------------------------------

@router.post("/simulator/stores/{store_id}/offline")
def simulate_store_offline(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Celá prodejna je pro simulátor nedosažitelná — všechna její simulovaná zařízení přes všechny gateway."""
    store, connection = load_simulator_store(db, current, store_id)
    _simulator().set_store_online(connection.id, store.id, False)
    return {"detail": "Prodejna je v simulátoru nedosažitelná", "store_id": str(store.id), "online": False}


@router.post("/simulator/stores/{store_id}/online")
def simulate_store_online(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    store, connection = load_simulator_store(db, current, store_id)
    _simulator().set_store_online(connection.id, store.id, True)
    return {"detail": "Prodejna je v simulátoru opět dosažitelná", "store_id": str(store.id), "online": True}


@router.post("/simulator/gateways/{gateway_id}/offline")
def simulate_gateway_offline(gateway_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Jedna gateway je nedosažitelná — jen zařízení směrovaná přes ni; ostatní gateway prodejny běží dál."""
    gateway, connection = load_simulator_gateway(db, current, gateway_id)
    _simulator().set_gateway_online(connection.id, gateway.id, False)
    return {"detail": "Gateway je v simulátoru nedosažitelná", "gateway_id": str(gateway.id), "online": False}


@router.post("/simulator/gateways/{gateway_id}/online")
def simulate_gateway_online(gateway_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    gateway, connection = load_simulator_gateway(db, current, gateway_id)
    _simulator().set_gateway_online(connection.id, gateway.id, True)
    return {"detail": "Gateway je v simulátoru opět dosažitelná", "gateway_id": str(gateway.id), "online": True}
