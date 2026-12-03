"""
8A-2B-4: správa ProviderConnection a Gateway (konfigurace infrastruktury, NE orchestrace hardware).

Pravidla, která drží tato vrstva (DB je vynutit neumí nebo nemá):
- NF-4: store-scoped connection (store_id NOT NULL) smí sloužit jen gateway SVÉ prodejny; tenant-wide
  connection (store_id NULL) libovolné prodejně téhož tenantu. Platí při založení gateway i při
  změně store_id connection (ta nesmí zneplatnit existující gateway ani zařízení).
- systémová topologie simulátoru (app/hardware/simulator_topology.py) je přes tuto správu NEMĚNNÁ,
- `config`/`attributes` nejsou schránka na tajemství: klíče vypadající jako tajemství se odmítnou,
  tajemství patří za `credential_ref` (jen odkaz; v odpovědích ani auditu se neobjevuje),
- strukturální pole (adaptér, režim, prodejna/connection gateway, druh) jsou po vytvoření neměnná,
- lifecycle gateway se mění jen explicitními akcemi; health a telemetrie nejsou administrativně
  zapisovatelné. PENDING -> ENROLLED/ACTIVE je vyhrazeno budoucímu enrollmentu (mTLS vs. podepsaný
  token není rozhodnuto) — žádná vlastní kryptografie tu nevzniká,
- adaptérově specifickou validaci vlastní adaptér (supported_connection_modes,
  validate_connection_config); tato vrstva se na konkrétní adaptér nikdy neptá,
- probe volá VÝHRADNĚ registrovaný adaptér nad uloženou connection — žádné URL z požadavku (SSRF).

Každá změna: validace -> zápis -> audit ve STEJNÉ transakci -> zahození snímku topologie session.
Audit používá existující akce INTEGRATION_CREATED/INTEGRATION_UPDATED (nativní enum `auditaction`;
vlastní akce by vyžadovaly migraci) a rozlišuje `entity_type` + `details.operation`.
"""
import json
import re
import uuid
from datetime import datetime, timezone
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser
from app.hardware.compat import invalidate_topology_cache, notify_io
from app.hardware.contracts import AdapterContext, ConfirmationLevel, ESLAdapterV2, OperationNotSupported
from app.hardware.display_state import (
    REQUIRABLE_CONFIRMATION_LEVELS, DisplaySyncState, effective_required_level, legacy_sync_status,
    parse_required_confirmation_level,
)
from app.hardware.registry import UnknownAdapterError, get_adapter_v2
from app.hardware.secrets import SecretResolutionError, get_secret_resolver
from app.hardware.simulator_topology import is_system_connection, is_system_gateway
from app.models.audit import AuditAction
from app.models.esl import ESLDevice, SyncStatus
from app.models.hardware import CONNECTION_MODES, GATEWAY_KINDS, ESLProviderConnection, Gateway, GatewayHealthTransition
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.models.store import Store
from app.services.audit_service import write_audit_log

SYSTEM_OWNED_DETAIL = "Systémová topologie simulátoru je spravována platformou a nelze ji přes správu měnit"
_RESERVED_NAME_PREFIX = "__system_"
_MAX_CONFIG_BYTES, _MAX_CONFIG_DEPTH = 16_384, 5
_SECRET_KEYS = frozenset({
    "password", "passwd", "secret", "token", "apikey", "accesstoken", "refreshtoken", "privatekey", "clientsecret",
    "credential", "credentials", "authorization",
})
_SECRET_SUFFIXES = ("password", "passwd", "secret", "token", "apikey", "privatekey")
_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.\-]*$")
_NOT_SUPPORTED = {"code": "NOT_SUPPORTED", "message": "Adaptér probe nepodporuje"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


# --- validace vstupu ------------------------------------------------------------------------------

def _looks_secret(key: str) -> bool:
    normalized = re.sub(r"[^a-z0-9]", "", key.lower())
    return normalized in _SECRET_KEYS or normalized.endswith(_SECRET_SUFFIXES)


def validate_technical_json(value: dict, field: str) -> dict:
    """Technická konfigurace: omezená velikost a hloubka, žádné klíče vypadající jako tajemství."""
    def walk(node, depth: int, path: str) -> None:
        if depth > _MAX_CONFIG_DEPTH:
            raise HTTPException(status_code=422, detail=f"{field}: příliš hluboké zanoření (max {_MAX_CONFIG_DEPTH})")
        if isinstance(node, dict):
            for key, child in node.items():
                if not isinstance(key, str) or len(key) > 100:
                    raise HTTPException(status_code=422, detail=f"{field}: neplatný klíč")
                if _looks_secret(key):
                    raise HTTPException(
                        status_code=422,
                        detail=f"{field}: klíč {path}{key} vypadá jako tajemství — tajemství patří za credential_ref",
                    )
                if depth == 0 and key == "system_owned":
                    raise HTTPException(status_code=422, detail=f"{field}: klíč system_owned je vyhrazený")
                walk(child, depth + 1, f"{path}{key}.")
        elif isinstance(node, list):
            for child in node:
                walk(child, depth + 1, path)
        elif not isinstance(node, (str, int, float, bool, type(None))):
            raise HTTPException(status_code=422, detail=f"{field}: nepodporovaný typ hodnoty")

    walk(value, 0, "")
    if len(json.dumps(value, ensure_ascii=False).encode()) > _MAX_CONFIG_BYTES:
        raise HTTPException(status_code=422, detail=f"{field}: příliš velké (max {_MAX_CONFIG_BYTES} bajtů)")
    return value


def validate_endpoint(endpoint: str | None) -> str | None:
    """Strukturovaná kontrola adresy. Schéma se nevynucuje (HTTPS vs. lokální gateway není rozhodnuto);
    adresu nikdy nenačítáme my — komunikuje jen adaptér."""
    if endpoint is None:
        return None
    endpoint = endpoint.strip()
    if not endpoint or any(ord(ch) < 32 or ch.isspace() for ch in endpoint):
        raise HTTPException(status_code=422, detail="endpoint: neplatná adresa")
    try:
        parts = urlsplit(endpoint)
        hostname, _port = parts.hostname, parts.port
    except ValueError:
        raise HTTPException(status_code=422, detail="endpoint: neplatná adresa") from None
    if not _SCHEME_RE.match(parts.scheme or "") or not hostname:
        raise HTTPException(status_code=422, detail="endpoint: neplatná adresa (očekává se schéma://host)")
    if parts.username is not None or parts.password is not None:
        raise HTTPException(status_code=422, detail="endpoint: přihlašovací údaje v adrese nejsou povoleny")
    return endpoint


def _validate_name(name: str) -> str:
    name = name.strip()
    if not name or name.startswith(_RESERVED_NAME_PREFIX):
        raise HTTPException(status_code=422, detail=f"Název nesmí být prázdný ani začínat {_RESERVED_NAME_PREFIX}")
    return name


def adapter_problems(adapter_key: str, connection_mode: str, config: dict, endpoint: str | None) -> list[str]:
    """Vendor-neutrální kontrola: adaptér existuje, režim je platný a adaptérem podporovaný, config projde adaptérem."""
    try:
        adapter: ESLAdapterV2 = get_adapter_v2(adapter_key)
    except UnknownAdapterError:
        return ["Nepodporovaný adapter_key"]
    if connection_mode not in CONNECTION_MODES:
        return ["Neplatný connection_mode"]
    if connection_mode not in adapter.describe().capabilities.supported_connection_modes:
        return ["Adaptér tento connection_mode nepodporuje"]
    return list(adapter.validate_connection_config(connection_mode, config, endpoint))


def confirmation_problems(adapter_key: str, required_confirmation_level: str | None) -> list[str]:
    """8A-2B-5: požadovaná úroveň potvrzení musí být ze slovníku a adaptér ji musí umět doložit — jinak
    by zařízení connection nikdy nemohla být IN_SYNC. Posuzuje se EFEKTIVNÍ úroveň (null = DISPLAY_CONFIRMED)."""
    if required_confirmation_level is not None:
        try:
            parse_required_confirmation_level(required_confirmation_level)
        except ValueError:
            return [f"Neplatná required_confirmation_level (povoleno: {', '.join(REQUIRABLE_CONFIRMATION_LEVELS)})"]
    try:
        maximum: ConfirmationLevel = get_adapter_v2(adapter_key).describe().capabilities.max_confirmation_level
    except UnknownAdapterError:
        return []  # neznámý adaptér hlásí adapter_problems
    required = effective_required_level(required_confirmation_level)
    if required.rank > maximum.rank:
        return [f"Adaptér umí potvrdit nejvýše {maximum.value}, connection vyžaduje {required.value} — "
                "zařízení by nikdy nebyla IN_SYNC. Nastavte required_confirmation_level výslovně."]
    return []


def _demote_insufficient_in_sync(db: Session, connection: ESLProviderConnection) -> None:
    """Po ZPŘÍSNĚNÍ požadavku: zařízení, která byla IN_SYNC na slabším důkazu, už IN_SYNC nejsou
    (jeden UPDATE, stav jde jen dolů — nahoru ho smí posunout až nový důkaz). Kompatibilní sync_status
    jde dolů ve stejném příkazu, aby nikdy nezůstal IN_SYNC bez IN_SYNC stavu displeje."""
    required = effective_required_level(connection.required_confirmation_level)
    insufficient = [level.value for level in ConfirmationLevel if level.rank < required.rank]
    (db.query(ESLDevice)
     .filter(ESLDevice.provider_connection_id == connection.id,
             ESLDevice.display_sync_state == DisplaySyncState.IN_SYNC.value,
             ESLDevice.confirmation_level.in_(insufficient))
     .update({ESLDevice.display_sync_state: DisplaySyncState.UNCONFIRMED.value,
              ESLDevice.sync_status: SyncStatus[legacy_sync_status(DisplaySyncState.UNCONFIRMED.value)]},
             synchronize_session=False))


def _store_in_tenant(db: Session, current: CurrentUser, store_id: uuid.UUID) -> Store:
    store = db.query(Store).filter(Store.tenant_id == current.tenant_id, Store.id == store_id).first()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")  # cizí tenant = stejné 404
    return store


def _audit(db: Session, current: CurrentUser, request: Request | None, *, created: bool, entity_type: str,
           entity_id: uuid.UUID, operation: str, store_id: uuid.UUID | None, summary: dict, extra: dict | None = None) -> None:
    """Bezpečný audit: jen jména změněných polí a netajná metadata — nikdy config, credential_ref ani tajemství."""
    write_audit_log(
        db, tenant_id=current.tenant_id,
        action=AuditAction.INTEGRATION_CREATED if created else AuditAction.INTEGRATION_UPDATED,
        user_id=current.user.id, user_display_name=current.user.full_name or current.user.email,
        entity_type=entity_type, entity_id=str(entity_id), store_id=store_id, source="MANUAL", new_value=summary,
        ip_address=request.client.host if request is not None and request.client else None,
        details={"operation": operation, **(extra or {})}, commit=False,
    )


def _commit(db: Session, conflict_detail: str) -> None:
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail=conflict_detail) from None
    invalidate_topology_cache(db)


# --- ProviderConnection ---------------------------------------------------------------------------

def get_connection(db: Session, current: CurrentUser, connection_id: uuid.UUID) -> ESLProviderConnection:
    connection = (db.query(ESLProviderConnection)
                  .filter(ESLProviderConnection.tenant_id == current.tenant_id, ESLProviderConnection.id == connection_id).first())
    if connection is None:
        raise HTTPException(status_code=404, detail="Provider connection nenalezena")
    return connection


def _mutable_connection(db: Session, current: CurrentUser, connection_id: uuid.UUID) -> ESLProviderConnection:
    connection = get_connection(db, current, connection_id)
    if is_system_connection(connection):
        raise HTTPException(status_code=409, detail=SYSTEM_OWNED_DETAIL)
    return connection


def _connection_summary(connection: ESLProviderConnection) -> dict:
    return {"name": connection.name, "adapter_key": connection.adapter_key, "connection_mode": connection.connection_mode,
            "store_id": str(connection.store_id) if connection.store_id else None, "admin_state": connection.admin_state,
            "required_confirmation_level": connection.required_confirmation_level,
            "credentials_configured": connection.credential_ref is not None}


def _scope_conflicts(db: Session, connection: ESLProviderConnection, store_id: uuid.UUID) -> bool:
    """NF-4: zneplatnila by store-scoped varianta connection nějakou existující gateway nebo zařízení?"""
    gateways = db.query(Gateway.id).filter(Gateway.provider_connection_id == connection.id, Gateway.store_id != store_id).first()
    devices = (db.query(ESLDevice.id).filter(ESLDevice.provider_connection_id == connection.id)
               .filter((ESLDevice.store_id.is_(None)) | (ESLDevice.store_id != store_id)).first())
    return gateways is not None or devices is not None


def create_connection(db: Session, current: CurrentUser, payload, request: Request | None) -> ESLProviderConnection:
    name = _validate_name(payload.name)
    if payload.store_id is not None:
        _store_in_tenant(db, current, payload.store_id)
    endpoint = validate_endpoint(payload.endpoint)
    config = validate_technical_json(payload.config, "config")
    problems = adapter_problems(payload.adapter_key, payload.connection_mode, config, endpoint)
    if not problems and payload.required_confirmation_level is not None:
        # Výchozí (null) úroveň se posuzuje až při validate/enable — nová connection je DISABLED.
        problems = confirmation_problems(payload.adapter_key, payload.required_confirmation_level)
    if problems:
        raise HTTPException(status_code=422, detail=problems[0])
    connection = ESLProviderConnection(
        tenant_id=current.tenant_id, store_id=payload.store_id, name=name, adapter_key=payload.adapter_key,
        connection_mode=payload.connection_mode, endpoint=endpoint, config=config,
        credential_ref=payload.credential_ref, admin_state="DISABLED",  # konfigurace sama nic nezapíná
        required_confirmation_level=payload.required_confirmation_level,
    )
    db.add(connection)
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Provider connection s tímto názvem už existuje") from None
    _audit(db, current, request, created=True, entity_type="ESLProviderConnection", entity_id=connection.id,
           operation="PROVIDER_CONNECTION_CREATED", store_id=connection.store_id, summary=_connection_summary(connection))
    _commit(db, "Provider connection s tímto názvem už existuje")
    return connection


def _credential_event(db: Session, current: CurrentUser, request: Request | None, connection, change: str) -> None:
    """8A-2B-12A: změna / rotace odkazu na přihlašovací údaje providera = bezpečnostní událost. Odkaz ani tajemství se
    nezapisují — jen která connection a co se stalo (set | rotated | removed)."""
    from app.services import security_events

    security_events.emit(
        db, security_events.CREDENTIAL_REF_CHANGED, tenant_id=current.tenant_id, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="ESLProviderConnection",
        entity_id=str(connection.id), store_id=connection.store_id,
        ip_address=request.client.host if request is not None and request.client else None,
        details={"change": change, "adapter_key": connection.adapter_key},
    )


def update_connection(db: Session, current: CurrentUser, connection_id: uuid.UUID, payload, request: Request | None) -> ESLProviderConnection:
    connection = _mutable_connection(db, current, connection_id)
    fields, changed = payload.model_fields_set, []
    if "name" in fields and payload.name is not None and payload.name.strip() != connection.name:
        connection.name = _validate_name(payload.name)
        changed.append("name")
    if "store_id" in fields and payload.store_id != connection.store_id:
        if payload.store_id is not None:
            _store_in_tenant(db, current, payload.store_id)
            if _scope_conflicts(db, connection, payload.store_id):
                raise HTTPException(status_code=409, detail="Connection už slouží gateway nebo zařízením jiné prodejny — rozsah nelze zúžit")
        connection.store_id = payload.store_id
        changed.append("store_id")
    if "endpoint" in fields and payload.endpoint != connection.endpoint:
        connection.endpoint = validate_endpoint(payload.endpoint)
        changed.append("endpoint")
    if "config" in fields and payload.config is not None and payload.config != connection.config:
        connection.config = validate_technical_json(payload.config, "config")
        changed.append("config")
    if ("required_confirmation_level" in fields
            and payload.required_confirmation_level != connection.required_confirmation_level):
        # Výslovná hodnota se ověřuje vždy; návrat na výchozí (null) jen u ENABLED connection —
        # povolená connection se nesmí stát nesplnitelnou, vypnutou zastaví až validate/enable.
        problems = []
        if payload.required_confirmation_level is not None or connection.admin_state == "ENABLED":
            problems = confirmation_problems(connection.adapter_key, payload.required_confirmation_level)
        if problems:
            db.rollback()
            raise HTTPException(status_code=422, detail=problems[0])
        connection.required_confirmation_level = payload.required_confirmation_level  # null = výchozí
        changed.append("required_confirmation_level")
        db.flush()
        _demote_insufficient_in_sync(db, connection)
    had_credentials = connection.credential_ref is not None
    credentials_changed = "credential_ref" in fields and payload.credential_ref != connection.credential_ref
    if credentials_changed:
        connection.credential_ref = payload.credential_ref  # výslovné null = smazat odkaz
    if {"endpoint", "config"} & set(changed):
        problems = adapter_problems(connection.adapter_key, connection.connection_mode, connection.config, connection.endpoint)
        if problems:
            db.rollback()
            raise HTTPException(status_code=422, detail=problems[0])
    if changed or credentials_changed:
        _audit(db, current, request, created=False, entity_type="ESLProviderConnection", entity_id=connection.id,
               operation="PROVIDER_CONNECTION_UPDATED", store_id=connection.store_id, summary=_connection_summary(connection),
               extra={"changed_fields": changed, "credentials_changed": credentials_changed})
        _commit(db, "Provider connection s tímto názvem už existuje")
        if credentials_changed:
            _credential_event(db, current, request, connection, "rotated" if had_credentials and connection.credential_ref else
                              "removed" if had_credentials else "set")
    return connection


def validate_connection(connection: ESLProviderConnection, tenant_id: uuid.UUID) -> dict:
    """Kontrola konfigurace BEZ jakéhokoliv síťového I/O a beze změny stavu. Neříká nic o konektivitě."""
    problems = adapter_problems(connection.adapter_key, connection.connection_mode, connection.config or {}, connection.endpoint)
    problems += confirmation_problems(connection.adapter_key, connection.required_confirmation_level)
    requires = False
    try:
        requires = get_adapter_v2(connection.adapter_key).describe().capabilities.requires_credentials
    except UnknownAdapterError:
        pass
    resolvable = None
    if connection.credential_ref is not None:
        try:
            resolvable = get_secret_resolver().exists(connection.credential_ref, tenant_id=tenant_id)
        except SecretResolutionError:
            resolvable = False
        if not resolvable:
            problems.append("Přihlašovací údaje nelze načíst")
    elif requires:
        problems.append("Adaptér vyžaduje přihlašovací údaje")
    return {"valid": not problems, "problems": problems, "credentials_configured": connection.credential_ref is not None,
            "credentials_required": requires, "credentials_resolvable": resolvable}


def set_connection_state(db: Session, current: CurrentUser, connection_id: uuid.UUID, enabled: bool, request: Request | None) -> ESLProviderConnection:
    connection = _mutable_connection(db, current, connection_id)
    target = "ENABLED" if enabled else "DISABLED"
    if connection.admin_state == target:
        return connection
    if enabled:
        result = validate_connection(connection, current.tenant_id)
        if not result["valid"]:
            raise HTTPException(status_code=422, detail={"message": "Connection nelze povolit", "problems": result["problems"]})
    connection.admin_state = target
    _audit(db, current, request, created=False, entity_type="ESLProviderConnection", entity_id=connection.id,
           operation=f"PROVIDER_CONNECTION_{target}", store_id=connection.store_id, summary=_connection_summary(connection))
    _commit(db, "Stav connection se nepodařilo změnit")
    return connection


def delete_connection(db: Session, current: CurrentUser, connection_id: uuid.UUID, request: Request | None) -> None:
    connection = _mutable_connection(db, current, connection_id)
    if connection.admin_state != "DISABLED":
        raise HTTPException(status_code=409, detail="Smazat lze jen vypnutou (DISABLED) connection")
    if (db.query(Gateway.id).filter(Gateway.provider_connection_id == connection.id).first() is not None
            or db.query(ESLDevice.id).filter(ESLDevice.provider_connection_id == connection.id).first() is not None):
        raise HTTPException(status_code=409, detail="Connection nelze smazat — odkazují na ni gateway nebo zařízení")
    # 8A-2B-6: historie fyzické exekuce se nemaže — connection, přes kterou někdy šla operace, zůstává.
    if (db.query(HardwareOperation.id).filter(HardwareOperation.provider_connection_id == connection.id).first() is not None
            or db.query(HardwareOperationAttempt.id)
            .filter(HardwareOperationAttempt.provider_connection_id == connection.id).first() is not None):
        raise HTTPException(status_code=409, detail="Connection nelze smazat — odkazuje na ni historie hardware operací")
    _audit(db, current, request, created=False, entity_type="ESLProviderConnection", entity_id=connection.id,
           operation="PROVIDER_CONNECTION_DELETED", store_id=connection.store_id, summary=_connection_summary(connection))
    db.delete(connection)
    _commit(db, "Connection nelze smazat — existují na ni závislé záznamy")


def _probe(connection: ESLProviderConnection, tenant_id: uuid.UUID, gateway_ids: tuple) -> dict:
    """Ruční probe přes REGISTROVANÝ adaptér nad uloženou connection. Nic nezapisuje (health je až 2B-8)."""
    try:
        adapter = get_adapter_v2(connection.adapter_key)
    except UnknownAdapterError:
        raise HTTPException(status_code=409, detail="Adaptér connection není dostupný") from None
    if not adapter.describe().capabilities.supports_health_observation:
        raise HTTPException(status_code=409, detail=_NOT_SUPPORTED)
    if connection.admin_state != "ENABLED":
        raise HTTPException(status_code=409, detail="Probe vyžaduje povolenou (ENABLED) connection")
    credentials = None
    if connection.credential_ref is not None:
        try:
            credentials = get_secret_resolver().resolve(connection.credential_ref, tenant_id=tenant_id)
        except SecretResolutionError:
            raise HTTPException(status_code=409, detail="Přihlašovací údaje nelze načíst") from None
    context = AdapterContext(tenant_id=tenant_id, adapter_key=connection.adapter_key, provider_connection_id=connection.id,
                             connection_mode=connection.connection_mode, connection_config=connection.config or {},
                             credentials=credentials, correlation_id=uuid.uuid4().hex)
    try:
        notify_io("observe_health")
        observations = adapter.observe_health(context, gateway_ids)
    except OperationNotSupported:
        raise HTTPException(status_code=409, detail=_NOT_SUPPORTED) from None
    return {"observations": [
        {"reachable": o.reachable, "gateway_id": str(o.gateway_id) if o.gateway_id else None, "status": o.status,
         "observed_at": o.observed_at.isoformat() if o.observed_at else None, "message": o.message}
        for o in observations
    ]}


def probe_connection(db: Session, current: CurrentUser, connection_id: uuid.UUID) -> dict:
    return _probe(get_connection(db, current, connection_id), current.tenant_id, ())


# --- Gateway --------------------------------------------------------------------------------------

def get_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID) -> Gateway:
    gateway = db.query(Gateway).filter(Gateway.tenant_id == current.tenant_id, Gateway.id == gateway_id).first()
    if gateway is None:
        raise HTTPException(status_code=404, detail="Gateway nenalezena")
    return gateway


def _mutable_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID) -> Gateway:
    gateway = get_gateway(db, current, gateway_id)
    if is_system_gateway(gateway):
        raise HTTPException(status_code=409, detail=SYSTEM_OWNED_DETAIL)
    return gateway


def _gateway_summary(gateway: Gateway) -> dict:
    return {"name": gateway.name, "kind": gateway.kind, "store_id": str(gateway.store_id),
            "provider_connection_id": str(gateway.provider_connection_id), "lifecycle_status": gateway.lifecycle_status}


def create_gateway(db: Session, current: CurrentUser, payload, request: Request | None) -> Gateway:
    name = _validate_name(payload.name)
    store = _store_in_tenant(db, current, payload.store_id)
    connection = get_connection(db, current, payload.provider_connection_id)  # cizí tenant = 404
    if payload.kind not in GATEWAY_KINDS:
        raise HTTPException(status_code=422, detail="Neplatný druh gateway")
    # NF-4: store-scoped connection smí sloužit jen gateway své prodejny.
    if connection.store_id is not None and connection.store_id != store.id:
        raise HTTPException(status_code=409, detail="Provider connection je vázaná na jinou prodejnu")
    gateway = Gateway(
        tenant_id=current.tenant_id, store_id=store.id, provider_connection_id=connection.id, name=name,
        kind=payload.kind, model=payload.model, external_id=payload.external_id,
        attributes=validate_technical_json(payload.attributes, "attributes"),
        lifecycle_status="PENDING", health_status="UNKNOWN",  # nic nebylo pozorováno ani enrollováno
    )
    db.add(gateway)
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Gateway s tímto názvem už v prodejně existuje") from None
    _audit(db, current, request, created=True, entity_type="Gateway", entity_id=gateway.id,
           operation="GATEWAY_CREATED", store_id=gateway.store_id, summary=_gateway_summary(gateway))
    _commit(db, "Gateway s tímto názvem už v prodejně existuje")
    return gateway


def update_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID, payload, request: Request | None) -> Gateway:
    gateway = _mutable_gateway(db, current, gateway_id)
    if gateway.lifecycle_status == "RETIRED":
        raise HTTPException(status_code=409, detail="Vyřazenou gateway nelze měnit")
    fields, changed = payload.model_fields_set, []
    if "name" in fields and payload.name is not None and payload.name.strip() != gateway.name:
        gateway.name = _validate_name(payload.name)
        changed.append("name")
    if "model" in fields and payload.model != gateway.model:
        gateway.model = payload.model
        changed.append("model")
    if "attributes" in fields and payload.attributes is not None and payload.attributes != gateway.attributes:
        gateway.attributes = validate_technical_json(payload.attributes, "attributes")
        changed.append("attributes")
    if changed:
        _audit(db, current, request, created=False, entity_type="Gateway", entity_id=gateway.id,
               operation="GATEWAY_UPDATED", store_id=gateway.store_id, summary=_gateway_summary(gateway),
               extra={"changed_fields": changed})
        _commit(db, "Gateway s tímto názvem už v prodejně existuje")
    return gateway


def gateway_action(db: Session, current: CurrentUser, gateway_id: uuid.UUID, action: str, request: Request | None) -> Gateway:
    """disable: * -> DISABLED · enable: DISABLED -> ACTIVE (byla-li enrollovaná) jinak PENDING · retire: * -> RETIRED (konečné)."""
    gateway = _mutable_gateway(db, current, gateway_id)
    now, state = _now(), gateway.lifecycle_status
    if state == "RETIRED":
        raise HTTPException(status_code=409, detail="Vyřazená gateway je v konečném stavu")
    if action == "disable":
        if state == "DISABLED":
            return gateway
        gateway.lifecycle_status, gateway.disabled_at = "DISABLED", now
    elif action == "enable":
        if state != "DISABLED":
            raise HTTPException(status_code=409, detail="Povolit lze jen vypnutou (DISABLED) gateway")
        gateway.lifecycle_status, gateway.disabled_at = ("ACTIVE" if gateway.enrolled_at else "PENDING"), None
    else:
        gateway.lifecycle_status, gateway.retired_at = "RETIRED", now
    gateway.lifecycle_changed_at = now
    _audit(db, current, request, created=False, entity_type="Gateway", entity_id=gateway.id,
           operation=f"GATEWAY_{gateway.lifecycle_status}", store_id=gateway.store_id, summary=_gateway_summary(gateway),
           extra={"previous_lifecycle_status": state})
    _commit(db, "Stav gateway se nepodařilo změnit")
    return gateway


def delete_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID, request: Request | None) -> None:
    gateway = _mutable_gateway(db, current, gateway_id)
    if gateway.lifecycle_status != "PENDING" or gateway.enrolled_at is not None:
        raise HTTPException(status_code=409, detail="Smazat lze jen nikdy nepoužitou (PENDING) gateway — provozní gateway se vyřazuje")
    referenced = (
        db.query(ESLDevice.id).filter((ESLDevice.gateway_id == gateway.id) | (ESLDevice.last_seen_gateway_id == gateway.id)).first() is not None
        or db.query(GatewayHealthTransition.id).filter(GatewayHealthTransition.gateway_id == gateway.id).first() is not None
        # 8A-2B-6: i operace a pokusy, které přes gateway šly, jsou historie.
        or db.query(HardwareOperation.id).filter(HardwareOperation.gateway_id == gateway.id).first() is not None
        or db.query(HardwareOperationAttempt.id).filter(HardwareOperationAttempt.gateway_id == gateway.id).first() is not None
    )
    if referenced:
        raise HTTPException(status_code=409, detail="Gateway nelze smazat — odkazují na ni zařízení nebo historie")
    _audit(db, current, request, created=False, entity_type="Gateway", entity_id=gateway.id,
           operation="GATEWAY_DELETED", store_id=gateway.store_id, summary=_gateway_summary(gateway))
    db.delete(gateway)
    _commit(db, "Gateway nelze smazat — existují na ni závislé záznamy")


def probe_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID) -> dict:
    gateway = get_gateway(db, current, gateway_id)
    connection = get_connection(db, current, gateway.provider_connection_id)
    if gateway.lifecycle_status != "ACTIVE":
        raise HTTPException(status_code=409, detail="Probe vyžaduje aktivní (ACTIVE) gateway")
    return _probe(connection, current.tenant_id, (gateway.id,))
