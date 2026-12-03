"""
8A-2B-11: PŘEPNUTÍ režimu prodejny a dorovnání po návratu do LIVE. Politika: app/hardware/store_mode.py;
čtení režimu pro rozhodování o hardware: app/services/store_mode_lookup.py.

PŘEPNUTÍ (`change_mode`) je JEDNA transakce:

    zámek řádku prodejny (FOR NO KEY UPDATE — souběžná přepnutí téže prodejny se seřadí; vkládání řádků,
        které na prodejnu odkazují cizím klíčem, zámek neblokuje)
    mimo LIVE:  zámky zařízení s ne-terminální operací -> advisory zámek rozpočtů -> zápis režimu ->
                zrušení operací PŘED hranicí odeslání (CANCELLED / STORE_MODE_*)
    do LIVE:    advisory zámek rozpočtů -> zápis režimu + příznak dorovnání -> náběh rozpočtu prodejny
    souhrn prodejny dostane režim hned; AuditLog (kdo, kdy, z -> na, počet zařízení) ve stejné transakci
    COMMIT

Advisory zámek je TENTÝŽ, pod kterým rozhoduje admission (tick dispatcheru i přímé provedení) a pod kterým čte
režim. Po commitu přepnutí mimo LIVE proto žádná admission nepustí odeslání podle starého režimu; odeslání, které
hranici překročilo dřív, je za hranicí a jen se ověří.

DOROVNÁNÍ PO NÁVRATU DO LIVE (`run_catchup`): ohraničená delta desired != confirmed prodejny -> jeden update job
(reason RECONNECT_CATCHUP, priorita dohánění) — stejná cesta jako po obnově konektivity (8A-2B-8). Díky desired
stavu jde na cenovku jen POSLEDNÍ obsah. Kolik se odešle naráz, řídí rozpočty a náběh rozpočtu prodejny
(`hardware_circuit_service.start_store_ramp`), ne tato služba. Příznak dorovnání zůstává, dokud delta není prázdná
a neuplynula krátká lhůta (příprava běžící v jiném procesu v okamžiku přepnutí mohla skončit ještě bez operace).
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, select, text, update
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware import store_mode
from app.hardware.store_mode import DISPATCH_MODES, LIVE
from app.models.audit import AuditAction
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.services import hardware_circuit_service as circuits
from app.services import hardware_operation_service as hw_ops
from app.services import store_mode_lookup
from app.services.audit_service import write_audit_log

logger = logging.getLogger(__name__)

ADMIN_ROLES = ("SUPER_ADMIN", "TENANT_ADMIN")
# Po návratu do LIVE drží příznak dorovnání nejméně tuto dobu (a déle, dokud delta není prázdná).
CATCHUP_GRACE_SECONDS = 60.0

# Zařízení, která po návratu do LIVE dostanou aktuální obsah: mají desired obsah, který není potvrzený.
_DELTA_CONDITION = (
    "d.store_id = :store AND d.lifecycle_status = 'ACTIVE' AND d.assigned_product_id IS NOT NULL "
    "AND d.desired_fingerprint IS NOT NULL AND d.display_sync_state <> 'IN_SYNC'"
)
_DELTA_COUNT = text(f"SELECT count(*) FROM esl_devices d WHERE {_DELTA_CONDITION}")
# Každé zařízení dostane po návratu do LIVE nejvýš JEDEN pokus dorovnání: jakmile pro něj od přepnutí vznikla
# SET_DISPLAY operace, řídí další průběh (retry, backoff, ověření) běžné mechanismy — zařízení, které obsah trvale
# odmítá nebo nikdy nepotvrdí, tak nedostává nový job při každém kroku. Rozpracovaná položka jobu se nezdvojuje.
_DELTA_DEVICES = text(f"""
SELECT d.id FROM esl_devices d
WHERE {_DELTA_CONDITION}
  AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE o.device_id = d.id AND o.kind = 'SET_DISPLAY'
                  AND o.created_at >= :since)
  AND NOT EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.esl_device_id = d.id AND i.status IN ('QUEUED', 'PROCESSING', 'RETRYING'))
ORDER BY d.id LIMIT :batch
""")
_DEVICE_COUNT = text("SELECT count(*) FROM esl_devices d WHERE d.store_id = :store AND d.lifecycle_status <> 'RETIRED'")
_OPEN_OPERATIONS = text("""
SELECT count(*) FILTER (WHERE status IN ('QUEUED', 'DISPATCHING', 'RETRY_WAIT', 'WAITING_CONNECTIVITY')) AS pre_boundary,
       count(*) FILTER (WHERE status IN ('SUBMITTED', 'ACCEPTED', 'VERIFY_REQUIRED')) AS post_boundary
FROM hardware_operations WHERE store_id = :store
  AND status IN ('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', 'VERIFY_REQUIRED')
""")
_PENDING_STORES = select(Store.id, Store.tenant_id, Store.dispatch_mode, Store.dispatch_mode_changed_at).where(
    Store.dispatch_catchup_pending.is_(True)).order_by(Store.dispatch_mode_changed_at, Store.id)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class ModeChangeNotAllowed(Exception):
    """Režim smí měnit jen TENANT_ADMIN / SUPER_ADMIN."""


def can_change_mode(role_name: str) -> bool:
    return role_name in ADMIN_ROLES


def default_mode() -> str:
    """Režim nově zakládané prodejny (STORE_DEFAULT_DISPATCH_MODE; integrace Demo Retail zakládá SHADOW)."""
    return settings.STORE_DEFAULT_DISPATCH_MODE


def preview(db: Session, store: Store) -> dict:
    """Co by přepnutí znamenalo — pro potvrzovací dialog. Jen čte (tři agregace nad jednou prodejnou)."""
    operations = db.execute(_OPEN_OPERATIONS, {"store": store.id}).one()
    return {
        "store_id": str(store.id), "dispatch_mode": store.dispatch_mode,
        "dispatch_mode_changed_at": store.dispatch_mode_changed_at.isoformat() if store.dispatch_mode_changed_at else None,
        "catchup_pending": bool(store.dispatch_catchup_pending),
        "devices_total": db.execute(_DEVICE_COUNT, {"store": store.id}).scalar() or 0,
        # Kolik zařízení se po přepnutí na LIVE aktualizuje (desired obsah, který není potvrzený).
        "devices_to_update": db.execute(_DELTA_COUNT, {"store": store.id}).scalar() or 0,
        # Kolik operací by přepnutí mimo LIVE zrušilo / nechalo jen doověřit.
        "operations_to_cancel": operations.pre_boundary or 0,
        "operations_to_verify": operations.post_boundary or 0,
        "compares_with_pos": store_mode.compares_with_pos(store.dispatch_mode),
    }


def change_mode(
    db: Session, *, tenant_id: uuid.UUID, store_id: uuid.UUID, mode: str, user_id: uuid.UUID | None,
    role_name: str, user_display_name: str | None = None, ip_address: str | None = None, reason: str | None = None,
    now: datetime | None = None,
) -> dict | None:
    """
    Přepne režim prodejny (viz hlavička modulu). Vrací souhrn změny, nebo None, když prodejna v tenantu není
    (API: 404). `ModeChangeNotAllowed` = volající není TENANT_ADMIN / SUPER_ADMIN (API: 403); neznámý režim =
    ValueError. Přepnutí na stejný režim nic nemění a nezapisuje audit. Commituje.
    """
    if mode not in DISPATCH_MODES:
        raise ValueError(f"Neznámý režim prodejny: {mode!r}")
    if not can_change_mode(role_name):
        raise ModeChangeNotAllowed()
    now = now or _utcnow()
    if db.in_transaction():
        db.commit()
    store = (db.query(Store).filter(Store.tenant_id == tenant_id, Store.id == store_id)
             .populate_existing().with_for_update(key_share=True).one_or_none())
    if store is None:
        db.rollback()
        return None
    previous = store.dispatch_mode
    if previous == mode:
        result = {**preview(db, store), "changed": False, "from": previous, "to": mode}
        db.rollback()
        return result

    devices_total = db.execute(_DEVICE_COUNT, {"store": store.id}).scalar() or 0
    devices_to_update = db.execute(_DELTA_COUNT, {"store": store.id}).scalar() or 0
    cancelled = {"cancelled": 0, "verifying": 0}
    ramped = 0
    if mode != LIVE:
        # Pořadí zámků: zařízení -> advisory -> operace (příprava drží zařízení a pak bere advisory).
        devices = hw_ops.lock_devices_with_open_operations(db, store.id)
        circuits.lock_dispatch(db, wait=True)
        store.dispatch_mode, store.dispatch_mode_changed_at, store.dispatch_catchup_pending = mode, now, False
        db.flush()
        cancelled = hw_ops.cancel_pre_boundary_operations(db, store.id, mode, devices, now=now)
    else:
        circuits.lock_dispatch(db, wait=True)
        store.dispatch_mode, store.dispatch_mode_changed_at = mode, now
        store.dispatch_catchup_pending = True
        db.flush()
        ramped = circuits.start_store_ramp(db, tenant_id, store.id, now=now)
    # Souhrn prodejny nese režim hned (přepočet ho jinak doplní až za interval).
    db.execute(update(StoreOperationalSummary).where(
        StoreOperationalSummary.tenant_id == tenant_id, StoreOperationalSummary.store_id == store.id,
    ).values(dispatch_mode=mode).execution_options(synchronize_session=False))
    details = {
        "change": "DISPATCH_MODE", "from": previous, "to": mode, "devices_total": devices_total,
        # Počet zařízení, kterých se změna týká: do LIVE = dostanou aktuální obsah; mimo LIVE = přestanou dostávat.
        "devices_affected": devices_to_update if mode == LIVE else devices_total,
        "devices_to_update": devices_to_update, "operations_cancelled": cancelled["cancelled"],
        "operations_verifying": cancelled["verifying"], "ramp_scopes": ramped,
    }
    if reason:
        details["reason"] = reason[:200]
    write_audit_log(
        db, tenant_id=tenant_id, action=AuditAction.STORE_UPDATED, user_id=user_id, user_display_name=user_display_name,
        entity_type="Store", entity_id=str(store.id), store_id=store.id, source="MANUAL", ip_address=ip_address,
        old_value={"dispatch_mode": previous}, new_value={"dispatch_mode": mode}, details=details, commit=False,
    )
    db.commit()
    store_mode_lookup.invalidate()
    hw_ops_jobs_settle(db)
    logger.warning("store_dispatch_mode_changed", extra={
        "tenant_id": str(tenant_id), "store_id": str(store_id), "mode_from": previous, "mode_to": mode,
        "user_id": str(user_id) if user_id else None, **{k: v for k, v in details.items() if k not in ("from", "to", "change")},
    })
    catchup = run_catchup(db, now=now, store_id=store_id) if mode == LIVE else {"devices": 0, "jobs": 0}
    return {"changed": True, **details, "catchup_devices": catchup["devices"], "store_id": str(store_id),
            "dispatch_mode": mode, "dispatch_mode_changed_at": now.isoformat()}


def hw_ops_jobs_settle(db: Session) -> None:
    """Po zrušení operací: přepočet stavu update jobů, jejichž položky zrušení změnilo (až po commitu)."""
    from app.services.esl_update_service import settle_job_statuses

    settle_job_statuses(db)


def run_catchup(db: Session, *, now: datetime | None = None, store_id: uuid.UUID | None = None) -> dict:
    """
    Jeden ohraničený krok dorovnání prodejen vrácených do LIVE (beat přes `gateway_health_service.evaluate`, hned po
    přepnutí i ruční spuštění). Na prodejnu nejvýš HW_RECONNECT_DELTA_BATCH zařízení na krok; zařízení s otevřenou
    SET_DISPLAY operací nebo rozpracovanou položkou jobu se nezakládá znovu. Bez prodejny s příznakem dorovnání
    stojí JEDEN dotaz. Volající předává session bez rozpracované práce. Vrací {"stores", "devices", "jobs"}.
    """
    from app.services.esl_update_service import create_update_job, dispatch_update_jobs

    now = now or _utcnow()
    statement = _PENDING_STORES if store_id is None else _PENDING_STORES.where(Store.id == bindparam("only", store_id))
    pending = db.execute(statement).all()
    db.rollback()
    result = {"stores": len(pending), "devices": 0, "jobs": 0}
    for row in pending:
        if row.dispatch_mode != LIVE:
            # Prodejna byla mezitím přepnuta zpět mimo LIVE — není co dorovnávat.
            db.execute(update(Store).where(Store.id == row.id, Store.dispatch_mode != LIVE).values(dispatch_catchup_pending=False))
            db.commit()
            continue
        device_ids = [r[0] for r in db.execute(_DELTA_DEVICES, {
            "store": row.id, "batch": settings.HW_RECONNECT_DELTA_BATCH, "since": row.dispatch_mode_changed_at or now})]
        db.rollback()
        if device_ids:
            job = create_update_job(db, tenant_id=row.tenant_id, device_ids=device_ids, requested_by=None, reason="RECONNECT_CATCHUP")
            dispatch_update_jobs(db, [job.id])
            result["devices"] += len(device_ids)
            result["jobs"] += 1
            continue
        changed_at = row.dispatch_mode_changed_at or now
        if now - changed_at >= timedelta(seconds=CATCHUP_GRACE_SECONDS):
            # Delta je prázdná a lhůta uplynula: dorovnání je hotové (jen pokud prodejnu mezitím nikdo nepřepnul).
            db.execute(update(Store).where(
                Store.id == row.id, Store.dispatch_mode == LIVE, Store.dispatch_mode_changed_at == row.dispatch_mode_changed_at,
            ).values(dispatch_catchup_pending=False))
            db.commit()
    if result["devices"]:
        logger.info("store_mode_catchup", extra=result)
    return result
