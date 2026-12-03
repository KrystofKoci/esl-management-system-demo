import uuid

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.core.deps import require_permission, CurrentUser
from app.models.auth import PermissionCode
from app.models.integration import Integration, IntegrationSync, IntegrationType
from app.services.providers.mock_provider import MockProductProvider
from app.services.providers.csv_provider import CSVProductProvider
from app.services.providers.rest_provider import RESTProductProvider
import logging

from app.core import secret_box
from app.core.config import settings
from app.core.logging_config import is_sensitive_key
from app.services.integration_security import (
    ERROR_MESSAGES,
    IntegrationError, audit_config, mask_config, merge_config_secrets, reject_mask_as_secret,
    validate_csv_filename, validate_rest_url,
)
from app.services.sync_service import run_sync
from app.services.audit_service import write_audit_log
from app.services.notification_service import notify_erp_sync_failed
from app.models.audit import AuditAction

router = APIRouter(prefix="/api/integrations", tags=["integrations"])
logger = logging.getLogger("app.integrations")


class IntegrationCreate(BaseModel):
    name: str
    type: IntegrationType
    config: dict = {}
    max_auto_price_change_percent: float = 50.0


class IntegrationUpdate(BaseModel):
    name: str | None = None
    config: dict | None = None
    is_active: bool | None = None
    max_auto_price_change_percent: float | None = None


def _build_provider(integration: Integration):
    if integration.type.value == "MOCK":
        return MockProductProvider()
    if integration.type.value == "CSV":
        cfg = integration.config or {}
        # SEC-PROD-2: jen názvy souborů v importním adresáři TOHOTO tenantu.
        return CSVProductProvider(integration.tenant_id, cfg.get("products_csv_path"), cfg.get("stores_csv_path"))
    if integration.type.value == "REST":
        cfg = integration.config or {}
        # SEC-PROD-4: secret se dešifruje až tady, těsně před použitím providerem.
        try:
            api_key = secret_box.reveal(cfg.get("api_key"), f"{integration.id}:api_key")
        except secret_box.SecretBoxError:
            raise IntegrationError("INTEGRATION_SECRET_UNREADABLE")
        return RESTProductProvider(cfg.get("base_url"), api_key)
    raise HTTPException(status_code=400, detail=f"Nepodporovaný typ integrace: {integration.type.value}")


def _validate_config(integration_type: IntegrationType, config: dict) -> None:
    """SEC-PROD-2: kontrola při uložení (bez sítě) — REST https + veřejný host, CSV jen název souboru."""
    try:
        reject_mask_as_secret(config)
        if integration_type == IntegrationType.REST:
            validate_rest_url(config.get("base_url"))
        elif integration_type == IntegrationType.CSV:
            validate_csv_filename(config.get("products_csv_path"))
            if config.get("stores_csv_path"):
                validate_csv_filename(config.get("stores_csv_path"))
    except IntegrationError as exc:
        raise HTTPException(status_code=422, detail=exc.public_message)


def _seal_secrets(integration_id: uuid.UUID, config: dict) -> dict:
    """
    SEC-PROD-4: citlivé hodnoty configu (api_key, password, token, ...) se ukládají zašifrované
    (AES-256-GCM, app/core/secret_box.py). Už šifrované hodnoty (ponechaný secret) beze změny.
    Production bez klíče = 422 (fail closed); dev/test bez klíče ukládá plaintext + WARNING.
    """
    sealed = {}
    for key, value in config.items():
        if (isinstance(key, str) and is_sensitive_key(key) and isinstance(value, str) and value
                and not secret_box.is_encrypted(value)):
            if secret_box.is_configured():
                value = secret_box.encrypt(value, f"{integration_id}:{key}")
            elif settings.is_production:
                raise HTTPException(status_code=422, detail=ERROR_MESSAGES["INTEGRATION_ENCRYPTION_NOT_CONFIGURED"])
            else:
                logger.warning("integration_secret_stored_unencrypted", extra={"integration_id": str(integration_id),
                                                                               "config_key": key})
        sealed[key] = value
    return sealed


def _out(i: Integration) -> dict:
    # SEC-PROD-2: secrets (api_key, password, token...) se nikdy nevracejí — jen maska.
    return {
        "id": str(i.id), "name": i.name, "type": i.type.value, "is_active": i.is_active,
        "config": mask_config(i.config), "max_auto_price_change_percent": i.max_auto_price_change_percent,
    }


@router.get("")
def list_integrations(
    db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    """
    QA audit finding (integrations credential exposure): dřív jen `get_current_user`
    (žádná permission kontrola), takže `config` — u REST providerů včetně `api_key` —
    mohla přečíst JAKÁKOLIV přihlášená role tenantu (READ_ONLY, STORE_OPERATOR, ...).
    `INTEGRATION_MANAGE` je stejná permission, jakou už vyžadují zápisové endpointy
    níže (create/update/sync) — čtení konfigurace/historie integrace je minimálně
    stejně citlivé jako její editace, žádná nová permission se nezavádí.
    """
    rows = db.query(Integration).filter(Integration.tenant_id == current.tenant_id).all()
    return [_out(i) for i in rows]


@router.post("", status_code=201)
def create_integration(
    payload: IntegrationCreate, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    """
    Konfigurace nové ERP integrace bez natvrdo zakódovaného konkrétního ERP
    (spec bod 22) — typ určuje pouze to, který `ProductProvider` se použije,
    connection parametry (cesta k CSV / URL API) jdou přes `config`.
    """
    _validate_config(payload.type, payload.config or {})
    integration_id = uuid.uuid4()  # id předem — je součástí AAD šifrovaných secrets
    integration = Integration(
        id=integration_id, tenant_id=current.tenant_id, name=payload.name, type=payload.type,
        config=_seal_secrets(integration_id, payload.config or {}), is_active=True,
        max_auto_price_change_percent=payload.max_auto_price_change_percent,
    )
    db.add(integration)
    db.commit()
    db.refresh(integration)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.INTEGRATION_CREATED, user_id=current.user.id,
        entity_type="Integration", entity_id=str(integration.id), source="MANUAL",
        new_value={"name": integration.name, "type": integration.type.value},
    )
    return _out(integration)


@router.patch("/{integration_id}")
def update_integration(
    integration_id: uuid.UUID, payload: IntegrationUpdate, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    integration = db.query(Integration).filter(Integration.tenant_id == current.tenant_id, Integration.id == integration_id).first()
    if not integration:
        raise HTTPException(status_code=404, detail="Integrace nenalezena")
    old_config = dict(integration.config or {})
    changes = payload.model_dump(exclude_unset=True)
    if changes.get("config") is not None:
        # SEC-PROD-2: maska/chybějící secret = ponechat stávající, None = odstranit, jinak nový.
        changes["config"] = merge_config_secrets(changes["config"], old_config)
        _validate_config(integration.type, changes["config"])
        changes["config"] = _seal_secrets(integration.id, changes["config"])
    for field, value in changes.items():
        setattr(integration, field, value)
    db.commit()
    db.refresh(integration)
    # SEC-PROD-2: audit nikdy neukládá secrets (redigované klíče i credentials v URL).
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.INTEGRATION_UPDATED, user_id=current.user.id,
        entity_type="Integration", entity_id=str(integration.id), source="MANUAL",
        old_value={"config": audit_config(old_config)}, new_value={"config": audit_config(integration.config)},
    )
    return _out(integration)


@router.post("/{integration_id}/sync")
def trigger_sync(
    integration_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    integration = db.query(Integration).filter(Integration.tenant_id == current.tenant_id, Integration.id == integration_id).first()
    if not integration:
        raise HTTPException(status_code=404, detail="Integrace nenalezena")

    try:
        provider = _build_provider(integration)
    except IntegrationError as exc:
        raise HTTPException(status_code=422, detail=exc.public_message)
    sync = run_sync(db, integration, provider, user_id=current.user.id)

    if sync.status.value == "FAILED":
        notify_erp_sync_failed(
            db, tenant_id=current.tenant_id, integration_id=str(integration.id),
            error=f"{sync.errors} chyb(a), viz flagged_price_changes / error_details",
        )

    return {
        "id": str(sync.id), "status": sync.status.value, "imported_products": sync.imported_products,
        "created_products": sync.created_products, "updated_products": sync.updated_products,
        "price_changes": sync.price_changes, "errors": sync.errors, "flagged_price_changes": sync.flagged_price_changes,
        "error_details": sync.error_details,
    }


@router.get("/{integration_id}/syncs")
def list_syncs(
    integration_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    rows = (
        db.query(IntegrationSync)
        .filter(IntegrationSync.tenant_id == current.tenant_id, IntegrationSync.integration_id == integration_id)
        .order_by(IntegrationSync.started_at.desc())
        .all()
    )
    return [
        {"id": str(s.id), "started_at": s.started_at.isoformat(), "ended_at": s.ended_at.isoformat() if s.ended_at else None,
         "status": s.status.value, "imported_products": s.imported_products, "created_products": s.created_products,
         "updated_products": s.updated_products, "price_changes": s.price_changes,
         "errors": s.errors, "flagged_price_changes": s.flagged_price_changes, "error_details": s.error_details} for s in rows
    ]


@router.get("/{integration_id}/syncs/{sync_id}")
def get_sync_detail(
    integration_id: uuid.UUID, sync_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.INTEGRATION_MANAGE)),
):
    """Detail jedné synchronizace vč. přesných chyb a flagged cenových změn (spec bod 24-25)."""
    s = (
        db.query(IntegrationSync)
        .filter(IntegrationSync.tenant_id == current.tenant_id, IntegrationSync.id == sync_id, IntegrationSync.integration_id == integration_id)
        .first()
    )
    if not s:
        raise HTTPException(status_code=404, detail="Synchronizace nenalezena")
    return {
        "id": str(s.id), "started_at": s.started_at.isoformat(), "ended_at": s.ended_at.isoformat() if s.ended_at else None,
        "status": s.status.value, "imported_products": s.imported_products, "created_products": s.created_products,
        "updated_products": s.updated_products, "deleted_products": s.deleted_products,
        "price_changes": s.price_changes, "errors": s.errors,
        "flagged_price_changes": s.flagged_price_changes, "error_details": s.error_details,
    }
