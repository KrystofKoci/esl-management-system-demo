"""
8A-2B-5: provozní pomocníci nad stavem displeje — přehled, invariant a NO-SEND bootstrap.

Nic z tohoto modulu neposílá obsah na hardware ani nezakládá update job.

BOOTSTRAP (`bootstrap_display_state`) řeší zařízení, která po migraci c6d7e8f9a0b1 nemají desired
otisk (stav UNKNOWN). Pro každé spočítá AKTUÁLNÍ desired obsah stejnou cestou jako aktualizace
(resolve_render_decision -> build_render_input -> kanonický render pipeline -> otisk pixelů; 8A-2B-9B) a zapíše ho přes
display_state.set_desired_content. Render se neukládá (žádný řádek esl_renders) a adaptér se nevolá.
Potvrzený otisk bootstrap NEVYMÝŠLÍ: použije jen ten, který už dříve zapsal readback (poll /
refresh-status). Výsledek:
    potvrzený otisk == desired   -> IN_SYNC (při dostatečné úrovni potvrzení)
    jinak                        -> PENDING; pravdu řekne další readback (shoda / DRIFT)
Zařízení bez produktu, s rozpracovaným update jobem (ten si desired zapíše sám) nebo s
nevyřešitelným renderem zůstávají UNKNOWN a jsou vykázána v počtech.

Je idempotentní (zpracovaná zařízení už nejsou kandidáty), po dávkách, jedno zařízení = jedna krátká
transakce pod řádkovým zámkem zařízení (stejný zámek jako update job a poll).
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import func, text
from sqlalchemy.orm import Session

from app.hardware.compat import prefetch_provider_connections, required_confirmation_level_of
from app.hardware.content_fingerprint import image_fingerprint
from app.hardware.display_state import DisplaySyncState, legacy_sync_status, level_satisfies, set_desired_content
from app.models.esl import ESLDevice, SyncStatus
from app.models.product import Product
from app.services.esl_update_service import (
    RenderDecisionFailed, drop_stale_legacy_in_sync, has_pending_update_job, resolve_render_decision,
)
from app.render.canonical import render_canonical_image
from app.render.model import RenderError
from app.services.render_profile import render_profile_of
from app.services.render_service import build_render_input

_UNKNOWN = DisplaySyncState.UNKNOWN.value

# IN_SYNC, které nesplňuje pravidlo: chybějící/rozdílné otisky, nebo důkaz slabší než EFEKTIVNÍ
# požadavek connection (NULL / nenavázané zařízení = DISPLAY_CONFIRMED). Musí být vždy prázdné.
_FALSE_IN_SYNC_SQL = text("""
    SELECT d.id, d.hardware_id, d.confirmation_level,
           COALESCE(c.required_confirmation_level, 'DISPLAY_CONFIRMED') AS required_level
    FROM esl_devices d
    LEFT JOIN esl_provider_connections c ON c.id = d.provider_connection_id
    WHERE d.display_sync_state = 'IN_SYNC'
      AND (d.desired_fingerprint IS NULL OR d.confirmed_fingerprint IS NULL
           OR d.desired_fingerprint <> d.confirmed_fingerprint
           OR array_position(CAST(:levels AS varchar[]), d.confirmation_level)
              < array_position(CAST(:levels AS varchar[]), COALESCE(c.required_confirmation_level, 'DISPLAY_CONFIRMED')))
    ORDER BY d.id
    LIMIT :limit
""")
_LEVELS = ["NONE", "PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED"]


def find_false_in_sync(db: Session, *, limit: int = 100) -> list[dict]:
    """Zařízení hlášená IN_SYNC v rozporu s pravidlem (včetně politiky connection). Prázdný seznam = OK."""
    return [dict(row._mapping) for row in db.execute(_FALSE_IN_SYNC_SQL, {"levels": _LEVELS, "limit": limit})]


def display_state_report(db: Session) -> dict:
    """Přesné počty stavu displeje (pro audit po migraci / bootstrapu)."""
    device = ESLDevice

    def grouped(column) -> dict:
        return {str(key): count for key, count in db.query(column, func.count()).group_by(column).order_by(column)}

    total = db.query(func.count(device.id)).scalar()
    desired = db.query(func.count(device.id)).filter(device.desired_fingerprint.isnot(None)).scalar()
    confirmed = db.query(func.count(device.id)).filter(device.confirmed_fingerprint.isnot(None)).scalar()
    return {
        "devices": total,
        "desired_fingerprint": {"populated": desired, "null": total - desired},
        "confirmed_fingerprint": {"populated": confirmed, "null": total - confirmed},
        "desired_version": grouped(device.desired_version),
        "confirmation_level": grouped(device.confirmation_level),
        "display_sync_state": grouped(device.display_sync_state),
        "sync_status": {key.split(".")[-1]: count for key, count in grouped(device.sync_status).items()},
        "false_in_sync": len(find_false_in_sync(db)),
        # Kompatibilní pole tvrdí IN_SYNC bez IN_SYNC stavu displeje (po migraci do prvního pollu/bootstrapu).
        "legacy_in_sync_without_display_in_sync": _stale_legacy_in_sync(db, None).count(),
    }


def bootstrap_display_state(
    db: Session, *, apply: bool = False, batch_size: int = 200, limit: int | None = None,
    tenant_id: uuid.UUID | None = None,
) -> dict:
    """Viz docstring modulu. `apply=False` (výchozí) nic nezapisuje a jen vykáže, co by nastalo."""
    report = {
        "mode": "apply" if apply else "dry-run", "candidates": 0, "desired_set": 0, "in_sync": 0, "unconfirmed": 0,
        "pending_no_confirmed_evidence": 0, "pending_confirmed_differs": 0,
        "left_unknown": {"no_product": 0, "pending_update_job": 0, "render_unresolvable": 0},
    }
    last_id = None
    while limit is None or report["candidates"] < limit:
        query = db.query(ESLDevice.id, ESLDevice.tenant_id).filter(
            ESLDevice.desired_fingerprint.is_(None), ESLDevice.display_sync_state == _UNKNOWN,
        )
        if tenant_id is not None:
            query = query.filter(ESLDevice.tenant_id == tenant_id)
        if last_id is not None:
            query = query.filter(ESLDevice.id > last_id)
        size = batch_size if limit is None else min(batch_size, limit - report["candidates"])
        batch = query.order_by(ESLDevice.id).limit(size).all()
        db.rollback()
        if not batch:
            break
        last_id = batch[-1].id
        now = datetime.now(timezone.utc)
        template_cache: dict = {}
        pricing_cache: dict = {}
        prefetch_provider_connections(db, {row.tenant_id for row in batch})
        for row in batch:
            report["candidates"] += 1
            _bootstrap_one(db, row.id, now=now, apply=apply, report=report, template_cache=template_cache,
                           pricing_cache=pricing_cache)
    report["legacy_in_sync_reset"] = reset_stale_legacy_in_sync(db, apply=apply, batch_size=batch_size, tenant_id=tenant_id)
    return report


def _stale_legacy_in_sync(db: Session, tenant_id: uuid.UUID | None):
    """Zařízení, kde kompatibilní sync_status tvrdí IN_SYNC, ale stav displeje IN_SYNC není —
    typicky hodnota z doby před migrací (shoda cen) u zařízení, která poll nenavštěvuje."""
    query = db.query(ESLDevice.id).filter(
        ESLDevice.sync_status == SyncStatus.IN_SYNC, ESLDevice.display_sync_state != DisplaySyncState.IN_SYNC.value,
    )
    return query.filter(ESLDevice.tenant_id == tenant_id) if tenant_id is not None else query


def reset_stale_legacy_in_sync(db: Session, *, apply: bool, batch_size: int = 200, tenant_id: uuid.UUID | None = None) -> int:
    """
    Dorovná kompatibilní sync_status DOLŮ podle stavu displeje (stejná projekce jako všude jinde:
    UNKNOWN -> UNKNOWN, jinak OUT_OF_SYNC). Po dávkách, bez hardware; `apply=False` jen spočítá.
    """
    if not apply:
        return _stale_legacy_in_sync(db, tenant_id).count()
    total = 0
    while True:
        ids = [row.id for row in _stale_legacy_in_sync(db, tenant_id).order_by(ESLDevice.id).limit(batch_size)]
        if not ids:
            return total
        for state in DisplaySyncState:
            if state is DisplaySyncState.IN_SYNC:
                continue
            total += (db.query(ESLDevice)
                      .filter(ESLDevice.id.in_(ids), ESLDevice.sync_status == SyncStatus.IN_SYNC,
                              ESLDevice.display_sync_state == state.value)
                      .update({ESLDevice.sync_status: SyncStatus[legacy_sync_status(state.value)]},
                              synchronize_session=False))
        db.commit()


def _bootstrap_one(db: Session, device_id, *, now: datetime, apply: bool, report: dict, template_cache: dict,
                   pricing_cache: dict) -> None:
    left = report["left_unknown"]
    device = db.query(ESLDevice).filter(ESLDevice.id == device_id).populate_existing().with_for_update(key_share=True).one_or_none()
    try:
        if device is None or device.desired_fingerprint is not None or device.display_sync_state != _UNKNOWN:
            report["candidates"] -= 1  # mezitím zpracováno jinde (update job) — už není kandidát
            return
        product = db.get(Product, device.assigned_product_id) if device.assigned_product_id else None
        if product is None or product.tenant_id != device.tenant_id:
            left["no_product"] += 1
            return
        if has_pending_update_job(db, tenant_id=device.tenant_id, device_id=device.id, now=now):
            left["pending_update_job"] += 1
            return
        try:
            pricing, template_version, background, _decision = resolve_render_decision(
                db, device.tenant_id, device, product, now=now, template_cache=template_cache,
                pricing_cache=pricing_cache,
            )
            # 8A-2B-9B: JEDNA cesta renderu — stejný RenderInput, profil (DeviceModel / legacy) a kanonický
            # renderer jako update tok (render pipeline z 8A-2B-10). Nic se neukládá ani neodesílá: bootstrap
            # potřebuje jen otisk obsahu, který by zařízení dostalo.
            render_input, _snapshot = build_render_input(
                template_version, product, pricing, profile=render_profile_of(db, device), background=background,
            )
            fingerprint = image_fingerprint(render_canonical_image(render_input))
        except (RenderDecisionFailed, RenderError):
            left["render_unresolvable"] += 1
            return
        required = required_confirmation_level_of(device)
        report["desired_set"] += 1
        if device.confirmed_fingerprint is None:
            report["pending_no_confirmed_evidence"] += 1
        elif device.confirmed_fingerprint != fingerprint:
            report["pending_confirmed_differs"] += 1
        elif level_satisfies(device.confirmation_level, required):
            report["in_sync"] += 1
        else:
            report["unconfirmed"] += 1
        if apply:
            set_desired_content(device, fingerprint, required=required, now=now)
            drop_stale_legacy_in_sync(device)
            db.commit()
    finally:
        db.rollback()  # uvolní zámek (po commitu no-op)
