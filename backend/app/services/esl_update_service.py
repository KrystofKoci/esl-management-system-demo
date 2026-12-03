"""
Spojuje rendering + adapter vrstvu skrze job queue (spec bod 26-27, 37).
Aktualizace NIKDY neprobíhá jako přímý nekontrolovaný HTTP request — vždy
vytvoří ESLUpdateJob(+Items), který lze zpracovat synchronně (MVP) nebo
přes Celery worker (produkce).

SÉMANTIKA DESIRED/CONFIRMED (8A-2B-5; stavový model je v app/hardware/display_state.py):
- Pravdou o synchronizaci je OBSAH: `desired_fingerprint` (otisk kanonického renderu, zapsaný PŘED
  odesláním) proti `confirmed_fingerprint` (otisk doložený readbackem) + `confirmation_level`.
  Výsledek je `display_sync_state`. Cena o synchronizaci NEROZHODUJE — je jen vstupem renderu.
- Přijetí příkazu (`submit`) není potvrzení: bez dostatečného důkazu je stav UNCONFIRMED.
- Kompatibilní pole, která dál čte API/UI a starší orchestrace, jsou jen PROJEKCE:
  `sync_status`  = IN_SYNC právě když display_sync_state == IN_SYNC; UNKNOWN když zařízení není
                   dosažitelné / hardware nebyl osloven / čerstvý dotaz nedal srovnatelný důkaz /
                   není desired obsah; jinak OUT_OF_SYNC,
  `actual_price` = `desired_price` ve chvíli, kdy byl potvrzen přesně desired obsah. Při neshodě
                   se NEMĚNÍ (z otisku cenu vyčíst nejde) — drží cenu naposledy potvrzeného obsahu,
  `desired_price` = cílová cena posledního pokusu (obchodní údaj).
- ESLUpdateJobItem SUCCESS znamená "tok příkazu doběhl" (příkaz přijat), ne "displej potvrzen" —
  SUCCESS + UNCONFIRMED je platná kombinace.

FYZICKÉ PROVEDENÍ (8A-2B-6). Job a položka jsou OBCHODNÍ záměr ("zařízení má zobrazovat svůj aktuální
obsah"); fyzickou práci nese trvalá HardwareOperation (app/services/hardware_operation_service.py):

    process_job_item
      1) příprava (prepare_display_update) — JEDNA transakce pod zámkem zařízení: rozhodnutí o renderu,
         kanonický render, desired otisk/verze, založení nebo sloučení SET_DISPLAY operace, odkaz
         z položky, a (8A-2B-6P) rovnou převzetí kroku: lease, řádek pokusu a hranice odeslání
         (`hw_ops.claim_in_transaction`) -> COMMIT. Adaptér se v ní nevolá.
      2) hw_ops.run_operation — až PO commitu: I/O mimo transakci (odeslání + okamžité ověření),
         finalizace jedním commitem. Běžná úspěšná položka = DVĚ transakce.
    Když krok převzít přímočaře nejde (operace čeká na termín, drží ji jiný executor, trasa je
    zablokovaná), příprava commitne operaci tak, jak je, a rozhodne běžný claim v `run_operation`.
    Výsledek do položek promítá `_SetDisplayHandler` (běží ve finalizaci operace).

Mapování stavu operace -> položka (jen pro položky, které na operaci čekají; terminální se nemění):
    QUEUED / DISPATCHING / SUBMITTED   PROCESSING   fyzická práce probíhá
    ACCEPTED / CONFIRMED               SUCCESS      příkaz přijat (potvrzení obsahu je věc display_sync_state)
    RETRY_WAIT / VERIFY_REQUIRED       RETRYING     next_retry_at = next_attempt_at operace
    FAILED                             FAILED
    CANCELLED / EXPIRED / SUPERSEDED   CANCELLED
`attempts` položky = obchodní pokusy, které skončily dřív, než operace vznikla (chyba konfigurace
renderu), + fyzická odeslání operace, kterých byla položka svědkem. Dotaz (ověření) se nepočítá.

KDO OPAKUJE. Jakmile položka odkazuje na operaci, fyzická opakování řídí VÝHRADNĚ operace (rozpočet
`max_attempts`, termín `next_attempt_at`, politika podle výsledku). Dřívější retry položky
(`schedule_item_retry` -> `process_job_item`) i stale-retry sweeper zůstávají jen jako PROBUZENÍ téže
operace: znovu projdou přípravou, připojí se ke stejné otevřené operaci a spustí tentýž executor.
Druhá fyzická cesta neexistuje; dvojí odeslání brání lease a hranice odeslání.
Starý retry položky dál sám řídí jen pokusy BEZ operace (deterministická chyba konfigurace renderu).
"""
import logging
import time
import uuid
from dataclasses import dataclass
from dataclasses import replace as dataclass_replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from sqlalchemy import and_, bindparam, exists, func, or_, select, update
from sqlalchemy import inspect as sa_inspect
from sqlalchemy import text as sa_text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Session

from app.hardware.compat import (
    HardwareConfigurationError, PreparedIO, blocked_query_result, is_configuration_block, prepare_device_io,
    adapter_key_of, required_confirmation_level_of, route_snapshot,
)
from app.hardware.contracts import CanonicalImage, OutcomeClass, QueryResult, SubmitOutcome
from app.hardware.device_lifecycle import DeviceLifecycle
from app.hardware.dispatch import priority_for
from app.hardware.display_state import (
    DisplaySyncState, apply_confirmation_evidence, apply_missing_evidence, apply_submit_outcome, legacy_sync_status,
    mark_desired_unresolvable, set_desired_content,
)
from app.hardware.operations import (
    TERMINAL_STATUSES, FailureClass, HardwareOperationKind, OperationStatus, Transition, retry_backoff_seconds,
    retry_or_fail, verify_undetermined,
)
from app.core.config import settings
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.hardware import store_mode
from app.services import dispatch_signal
from app.services import hardware_dispatcher
from app.services import hardware_operation_service as hw_ops
from app.services import store_mode_lookup
from app.services.hardware_operation_service import OperationHandler, StepContext
from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import (
    ESLDevice, ESLUpdateJob, ESLUpdateJobItem, ESLRender, ESLTemplate, ESLTemplateVersion,
    JobStatus, SyncStatus, ESLStatus, TemplateRole,
)
from app.models.product import Product, Promotion
from app.models.tenant import Tenant
from app.services.pricing_service import (
    EffectivePricing, InvalidBasePriceError, PricingPrefetch, PricingTenantMismatchError, prefetch_pricing_inputs,
    prefetch_promotions, resolve_effective_pricing,
)
from app.hardware.encoding import encoder_for
from app.render.model import RenderError, RenderInput, render_key as compute_render_key
from app.services import artifact_service
from app.services.render_profile import render_profile_of
from app.services import pricing_service
from app.services.render_service import build_render_fingerprint, build_render_input
from app.services.audit_service import write_audit_log
from app.services.notification_service import (
    notify_update_failed, notify_price_mismatch, notify_low_battery, notify_battery_recovered,
    notify_esl_offline, notify_offline_recovered, find_active_event, resolve_event,
    notify_update_retry_exhausted, resolve_active_event, find_active_events,
)
from app.models.audit import AuditAction

logger = logging.getLogger(__name__)

# Stavy ESLUpdateJob, které znamenají, že aktualizace na zařízení ještě
# nedoběhla do konce (spec bod 26-27). PROMO-2.1: zůstává jako dokumentace
# "které stavy jsou vůbec netermální" (SUCCESS/FAILED/CANCELLED nejsou nikdy
# pending), ale o samotném pending rozhodování už NEROZHODUJE přímo — viz
# `_pending_item_filter` níže, jediné skutečné místo pravdy od této fáze.
PENDING_JOB_STATUSES = (JobStatus.QUEUED, JobStatus.PROCESSING, JobStatus.RETRYING)

# PROMO-2.1: jak dlouho po `next_retry_at` (plánovaném čase automatického
# retry) se item ještě považuje za legitimně čekající, než ho
# `recover_stale_retrying_items` (sweeper) i canonický pending filtr začnou
# považovat za "stale" (ztracená Celery retry zpráva). Musí být VÝRAZNĚ větší
# než reálný `worker._compute_retry_countdown` rozsah (5-15 s pro
# max_attempts=3), aby sweeper nikdy nezávodil s normálním schedulingem a
# aby ani déle zpožděné (ale stále na cestě) doručení zprávy brokerem
# neoznačil za stale předčasně.
STALE_RETRY_GRACE = timedelta(minutes=5)
STALE_RETRY_BATCH = 1000   # 8A-SCALE-1G: zaseknutých RETRYING položek na jeden běh sweepu
# 8A-2B-8: položka, jejíž operace čeká na konektivitu, není "ztracený retry" — sweeper ji nechává být.
CONNECTIVITY_ITEM_HOLD = timedelta(hours=24)
CONNECTIVITY_WAITING_MESSAGE = "Čeká na konektivitu: trasa k zařízení je dočasně nedostupná"


def _next_retry_delay_seconds(attempts: int) -> int:
    """
    Lazy import kvůli cyklické závislosti worker.py <-> esl_update_service.py
    (stejný vzor jako `_schedule_automatic_retry_if_needed` níže) — potřebujeme
    PŘESNĚ STEJNÝ backoff vzorec, jaký `worker.schedule_item_retry` skutečně
    použije pro `apply_async(countdown=...)`, aby `next_retry_at` odpovídalo
    reálně naplánovanému okamžiku, ne jen odhadu.
    """
    from app.worker import _compute_retry_countdown
    return _compute_retry_countdown(attempts)


def _apply_retry_outcome(item: ESLUpdateJobItem, *, now: datetime) -> None:
    """
    PROMO-2.1B: JEDINÉ místo, které — nad JIŽ zvýšeným `item.attempts` (viz
    vrchol `process_job_item`, kde se increment provádí PŘESNĚ JEDNOU za
    reálné volání) — rozhoduje FAILED vs. RETRYING + `next_retry_at`.
    Záměrně samo `attempts` NEINKREMENTUJE: dřív (PROMO-2.1) to dělalo, což
    znamenalo, že i sweeperovo "znovu naplánuj" (`recover_stale_retrying_items`,
    žádná skutečná execution) tiše spotřebovávalo retry budget — oprava viz
    PROMO-2.1B audit bod A. FAILED větev vždy vyčistí retry metadata
    (next_retry_at = NULL).
    """
    if item.attempts >= item.max_attempts:
        item.status = JobStatus.FAILED
        item.next_retry_at = None
    else:
        item.status = JobStatus.RETRYING
        item.next_retry_at = now + timedelta(seconds=_next_retry_delay_seconds(item.attempts))


# =====================================================================================
# PERF-3-FIX-02B: persistentní DELIVERY BACKOFF.
#
# Trvale nedoručitelné zařízení (offline, trvale odmítá příkaz) dřív dostávalo NOVÝ automatický
# job každou minutu (campaign reconcile) / každý poll (recovery) — každý se 3 pokusy, ESL_UPDATE_FAILED
# a UPDATE_RETRY_EXHAUSTED. Backoff je uložen na zařízení (přežije restart workeru i aplikace):
#   - zvyšuje se AŽ po skutečném vyčerpání delivery pokusů jednoho item (FAILED po max_attempts),
#     ne po jednotlivém transientním retry; konfigurační chyby (šablona/cena) mají vlastní suppression;
#   - blokuje jen AUTOMATICKÉ vytváření NOVÝCH aktualizací (campaign reconcile, promotion reconcile,
#     poll recovery). Ruční update, ERP propagace, retry existujících item a sweeper ho nekontrolují;
#   - během backoffu se nic neukládá "napevno": po expiraci reconciliace spočítá NEJNOVĚJŠÍ kanonický
#     stav (cena/šablona) — změna mezitím se neztratí;
#   - reset: potvrzené doručení (příkaz přijat + nezávislý readback IN_SYNC v process_job_item) a
#     návrat zařízení OFFLINE -> ONLINE (vyřešení ESL_OFFLINE incidentu v pollu).
# =====================================================================================
DELIVERY_BACKOFF_MINUTES = (2, 4, 8, 16, 32, 60)
DELIVERY_FAILURE_STAGES = frozenset({"command_rejected", "unexpected_error", "stale_retry_recovery_exhausted"})


def delivery_backoff_minutes(failures: int) -> int:
    """Délka backoffu po `failures`-tém po sobě jdoucím vyčerpaném doručení: 2, 4, 8, 16, 32, pak 60 (cap)."""
    if failures <= 0:
        return 0
    return DELIVERY_BACKOFF_MINUTES[min(failures, len(DELIVERY_BACKOFF_MINUTES)) - 1]


def delivery_backoff_active(device: ESLDevice, now: datetime) -> bool:
    """True = automatické reconciliace pro zařízení teď NEZAKLÁDAJÍ nový job (volat pod zámkem zařízení)."""
    return device.delivery_retry_after is not None and device.delivery_retry_after > now


DELIVERY_OFFLINE_REASON = "DEVICE_OFFLINE"


def register_delivery_exhausted(db: Session, device: ESLDevice, *, now: datetime, reason: str | None) -> None:
    """Atomický increment (UPDATE ... RETURNING — žádný lost update ani při souběžných transakcích)
    + nový `delivery_retry_after` a příčina. Nekomituje (commit dělá volající spolu s FAILED výsledkem item)."""
    from sqlalchemy import update
    from sqlalchemy.orm.attributes import set_committed_value

    failures = db.execute(
        update(ESLDevice).where(ESLDevice.id == device.id)
        .values(delivery_failures=ESLDevice.delivery_failures + 1)
        .returning(ESLDevice.delivery_failures)
        .execution_options(synchronize_session=False)
    ).scalar_one()
    retry_after = now + timedelta(minutes=delivery_backoff_minutes(failures))
    reason = (reason or "UNKNOWN")[:32]
    db.execute(
        update(ESLDevice).where(ESLDevice.id == device.id)
        .values(delivery_retry_after=retry_after, delivery_backoff_reason=reason)
        .execution_options(synchronize_session=False)
    )
    set_committed_value(device, "delivery_failures", failures)
    set_committed_value(device, "delivery_retry_after", retry_after)
    set_committed_value(device, "delivery_backoff_reason", reason)
    logger.info("delivery_backoff_registered", extra={
        "tenant_id": str(device.tenant_id), "device_id": str(device.id), "hardware_id": device.hardware_id,
        "delivery_failures": failures, "delivery_retry_after": retry_after.isoformat(), "reason": reason,
    })


def reset_delivery_backoff(device: ESLDevice) -> bool:
    """Potvrzené doručení / návrat online -> okamžitě způsobilé. Zapisuje jen při aktivním stavu (bez SQL
    navíc pro běžné úspěšné doručení); nekomituje. Vrací True, pokud něco resetovalo."""
    if device.delivery_failures or device.delivery_retry_after is not None or device.delivery_backoff_reason:
        device.delivery_failures = 0
        device.delivery_retry_after = None
        device.delivery_backoff_reason = None
        return True
    return False


def _signal_retry_exhausted_if_final(
    db: Session, job: ESLUpdateJob, item: ESLUpdateJobItem, device: ESLDevice, *, stage: str,
    delivery_reason: str | None = None, final: bool = False,
) -> None:
    """
    OPS-2: po `_apply_retry_outcome` (nebo sweeperově finalizaci) — pokud item
    právě SKUTEČNĚ skončil FINÁLNĚ FAILED kvůli vyčerpání retry budgetu, zapíše
    idempotentní `UPDATE_RETRY_EXHAUSTED` signál (viz
    notification_service.notify_update_retry_exhausted). RETRYING pokus = no-op.
    Běží v SAVEPOINTu: případné selhání signálu se zaloguje, ale nezmění
    existující FAILED/OUT_OF_SYNC/AuditLog/UPDATE_FAILED zápis volajícího.

    8A-2B-6 `final=True`: o konečnosti rozhodla hardware operace (FAILED) — i po jediném odeslání,
    když ho hardware trvale odmítl nebo je trasa administrativně vypnutá. Počet pokusů položky pak
    konečnost neurčuje.
    """
    if item.status != JobStatus.FAILED or (not final and item.attempts < item.max_attempts):
        return
    if stage in DELIVERY_FAILURE_STAGES:
        # PERF-3-FIX-02B: vyčerpané DORUČENÍ (ne konfigurační chyba) -> persistentní backoff zařízení.
        # Mimo savepoint níže: selhání diagnostického signálu nesmí backoff vrátit.
        register_delivery_exhausted(db, device, now=datetime.now(timezone.utc), reason=delivery_reason or stage.upper())
    ids = {"job_id": str(job.id), "job_item_id": str(item.id), "device_id": str(device.id), "tenant_id": str(job.tenant_id)}
    try:
        with db.begin_nested():
            notify_update_retry_exhausted(
                db, tenant_id=job.tenant_id, device_id=ids["device_id"], hardware_id=device.hardware_id,
                job_id=ids["job_id"], job_item_id=ids["job_item_id"], attempts=item.attempts,
                max_attempts=item.max_attempts, stage=stage, error=item.last_error,
            )
            # NOTIFY-2: vyčerpání retry = STAV jediného otevřeného UPDATE_FAILED incidentu
            # (payload retry_exhausted/exhausted_at/attempts/stage/job/item) + eskalační
            # notifikace nejvýš jednou za epizodu. Marker výše zůstává jen jako historie.
            open_incident = find_active_event(
                db, tenant_id=job.tenant_id, event_type="UPDATE_FAILED",
                entity_type="ESLDevice", entity_id=ids["device_id"],
            )
            if open_incident is not None:
                from app.services.notifications import escalate_retry_exhausted
                escalate_retry_exhausted(
                    db, open_incident, attempts=item.attempts, max_attempts=item.max_attempts, stage=stage,
                    job_id=ids["job_id"], job_item_id=ids["job_item_id"],
                )
    except Exception:  # noqa: BLE001 — diagnostický signál nesmí změnit výsledek pokusu
        logger.exception("update_retry_exhausted_signal_failed", extra={**ids, "stage": stage})


def _pending_item_filter(now: datetime):
    """
    PROMO-2.1: JEDINÁ kanonická definice "tento ESLUpdateJobItem je pořád
    legitimně pending" (zadání bod 5 — "Preferuj jednu canonical definition
    aktivního/pending jobu"), sdílená mezi `has_pending_update_job`,
    `get_pending_update_device_query` a (konceptuálně) sweeperem níže.

    QUEUED/PROCESSING jsou vždy pending (krátkodobé, neřeší se tu staleness).
    RETRYING je pending JEN pokud jeho efektivní naplánovaný čas dalšího
    pokusu (next_retry_at, nebo — u řádků z doby PŘED touto migrací, kde je
    NULL — zpětně kompatibilní náhrada `updated_at`, tj. kdy naposledy
    přešel do RETRYING) ještě NEPŘEKROČIL `STALE_RETRY_GRACE`. Jakmile ano,
    item už NENÍ považován za pending — nemůže tedy navždy blokovat
    `reconcile_device_after_recovery`/`reconcile_promotion_prices` (zadání
    bod 5 "nesmí jednoduše ignorovat všechny staré RETRYING podle created_at" —
    tady se NEPOUŽÍVÁ created_at ani hrubé stáří celého jobu, ale přesná
    retry metadata na úrovni itemu). Skutečné zotavení/finalizaci stale
    itemu dělá výhradně `recover_stale_retrying_items` (sweeper) — tento
    filtr jen přestává takový item počítat jako "blokující".
    """
    cutoff = now - STALE_RETRY_GRACE
    effective_deadline = func.coalesce(ESLUpdateJobItem.next_retry_at, ESLUpdateJobItem.updated_at)
    return or_(
        ESLUpdateJobItem.status.in_((JobStatus.QUEUED, JobStatus.PROCESSING)),
        and_(ESLUpdateJobItem.status == JobStatus.RETRYING, effective_deadline >= cutoff),
    )


def get_pending_update_device_query(db: Session, *, tenant_id: uuid.UUID, now: datetime | None = None):
    """
    Vrátí SQLAlchemy query s DISTINCT esl_device_id všech zařízení tenantu,
    která mají alespoň jednu genuinně pending ESLUpdateJobItem (viz
    `_pending_item_filter`). Volající si z ní podle potřeby udělá buď
    `.count()` (dashboard KPI), nebo ji použije jako IN subselect (filtr
    seznamu ESL). Záměrně NEPOUŽÍVÁ device.sync_status jako náhradu —
    sync_status je projekce stavu obsahu displeje, ne to, jestli na zařízení
    ještě běží/čeká update job (viz komentář u confirm_device_state níže).

    PROMO-2.1: dřív šlo o JOIN přes `ESLUpdateJob.status` (agregovaný stav
    jobu) — teď se filtruje přímo na úrovni `ESLUpdateJobItem` (má vlastní
    `tenant_id`, žádný JOIN na `ESLUpdateJob` proto není potřeba), aby stale
    RETRYING item nemohl přes hrubší job-level agregaci navždy blokovat
    (viz `_pending_item_filter`).
    """
    now = now or datetime.now(timezone.utc)
    return (
        db.query(ESLUpdateJobItem.esl_device_id)
        .filter(ESLUpdateJobItem.tenant_id == tenant_id, _pending_item_filter(now))
        .distinct()
    )


def create_price_propagation_job(
    db: Session, *, tenant_id: uuid.UUID, product_id: uuid.UUID,
    requested_by: uuid.UUID | None, reason: str,
) -> ESLUpdateJob | None:
    """PERF-2C: jen ZALOŽÍ (a commitne) update job pro všechna ESL tenantu přiřazená k produktu —
    zpracování řeší volající (`dispatch_update_jobs`, hromadně pro víc produktů najednou)."""
    device_ids = [
        row.id for row in db.query(ESLDevice.id).filter(
            ESLDevice.tenant_id == tenant_id, ESLDevice.assigned_product_id == product_id
        ).all()
    ]
    if not device_ids:
        return None
    return create_update_job(db, tenant_id=tenant_id, device_ids=device_ids, requested_by=requested_by, reason=reason)


def propagate_price_change_to_assigned_devices(
    db: Session, *, tenant_id: uuid.UUID, product_id: uuid.UUID,
    requested_by: uuid.UUID | None, reason: str, inline: bool = False,
) -> None:
    """
    Najde všechna ESL daného tenantu přiřazená k product_id a spustí pro ně
    existující update workflow. JEDINÉ oficiální místo pro tuto propagaci —
    používá se z více míst (ERP sync, naplánovaná cena, okamžitá ruční změna),
    aby nevznikaly další kopie stejné logiky "najdi ESL podle produktu + spusť job".

    Chyby JEDNOTLIVÝCH zařízení (např. offline gateway) řeší per-item retry/fail
    uvnitř process_update_job() a sem se nepropagují jako výjimka. Pokud by
    přesto něco selhalo mimo tuto vnitřní ochranu (např. výpadek DB při
    vytváření samotného jobu), výjimka odsud vyletí ven — volající, kterému
    záleží na tom, aby jeho vlastní (již potvrzená) operace kvůli tomu
    neselhala, si ji MUSÍ obalit vlastním try/except + db.rollback()
    (viz použití v api/routes/products.py::change_price).

    PERF-2C: `inline=True` = zpracovat hned v tomto volání (interaktivní změna ceny jednoho produktu
    přes API — omezený počet ESL, uživatel čeká výsledek). Jinak `dispatch_update_jobs` (v produkci
    asynchronně v ohraničených chunkách na frontě `updates`).
    """
    job = create_price_propagation_job(
        db, tenant_id=tenant_id, product_id=product_id, requested_by=requested_by, reason=reason,
    )
    if job is None:
        return
    if inline:
        process_update_job(db, job, user_id=requested_by)
    else:
        dispatch_update_jobs(db, [job.id], user_id=requested_by)


def create_update_job(
    db: Session, *, tenant_id: uuid.UUID, device_ids: list[uuid.UUID],
    requested_by: uuid.UUID | None, reason: str = "MANUAL", refresh: bool = True, commit: bool = True,
) -> ESLUpdateJob:
    """`commit=False` (PERF-2D): jen flush — volající commitne job ve SVÉ transakci (ERP import
    zakládá joby jedné dávky atomicky s cenovými změnami, které je vyvolaly) a dispatchuje až po
    commitu. Výchozí chování (commit + refresh) beze změny."""
    job = ESLUpdateJob(
        tenant_id=tenant_id,
        status=JobStatus.QUEUED,
        requested_by=requested_by,
        requested_at=datetime.now(timezone.utc),
        reason=reason,
    )
    db.add(job)
    db.flush()

    for device_id in device_ids:
        db.add(ESLUpdateJobItem(tenant_id=tenant_id, job_id=job.id, esl_device_id=device_id, status=JobStatus.QUEUED))

    if not commit:
        return job
    db.commit()
    if refresh:  # PERF-2C: hromadný fan-out potřebuje jen id (sa_inspect identity), ne další SELECT
        db.refresh(job)
    return job


def _resolve_target_price(product: Product, promotion: Promotion | None) -> float:
    return float(promotion.promo_price if promotion else product.base_price)


def _get_default_template_version(db: Session, tenant_id: uuid.UUID) -> ESLTemplateVersion | None:
    """
    Výchozí publikovaná šablona pro tenant, použitá když zařízení nemá vlastní
    `assigned_template_id`. Žádný nový DB koncept (žádný is_default sloupec) —
    deterministický výběr: nejstarší aktivní šablona TOHOTO tenantu, která má
    alespoň jednu publikovanou verzi, a její nejnovější publikovaná verze.
    Striktně tenant-scoped (filtr na tenant_id v obou dotazech) — nikdy nevrátí
    šablonu jiného tenantu, ani při shodném názvu/pořadí.
    """
    default_template = (
        db.query(ESLTemplate)
        .filter(ESLTemplate.tenant_id == tenant_id, ESLTemplate.is_active == True)  # noqa: E712
        .join(ESLTemplateVersion, ESLTemplateVersion.template_id == ESLTemplate.id)
        .filter(ESLTemplateVersion.is_published == True)  # noqa: E712
        .order_by(ESLTemplate.created_at.asc())
        .first()
    )
    if not default_template:
        return None

    return (
        db.query(ESLTemplateVersion)
        .filter(
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.template_id == default_template.id,
            ESLTemplateVersion.is_published == True,  # noqa: E712
        )
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )


def _get_assigned_template_version(
    db: Session, tenant_id: uuid.UUID, template_id: uuid.UUID,
) -> ESLTemplateVersion | None:
    """
    Nejvyšší PUBLIKOVANÁ verze explicitně přiřazené šablony zařízení — ale JEN pokud
    šablona patří `tenant_id` a je aktivní (a verze patří témuž tenantu). Šablona jiného
    tenantu, neaktivní nebo bez publikované verze = None (volající padá na výchozí
    šablonu tenantu, stejně jako dřív u šablony bez publikované verze).
    """
    return (
        db.query(ESLTemplateVersion)
        .join(ESLTemplate, ESLTemplate.id == ESLTemplateVersion.template_id)
        .filter(
            ESLTemplate.id == template_id,
            ESLTemplate.tenant_id == tenant_id,
            ESLTemplate.is_active.is_(True),
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.is_published.is_(True),
        )
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )


def _select_canonical_basic_template_version(db: Session, tenant_id: uuid.UUID) -> ESLTemplateVersion | None:
    """
    PROMO-3A3B AUTO/BASE: jediná aktivní BASIC šablona tenantu — šablona se
    identifikuje VÝHRADNĚ přes `ESLTemplate.role`, nikdy podle jména (zadání
    bod 4). DB partial unique index `uq_esl_templates_one_active_basic_per_tenant`
    garantuje nejvýš jednu aktivní BASIC šablonu na tenant, takže `.first()` je
    bezpečné. Vrací její nejvyšší PUBLIKOVANOU verzi (nebo None, pokud žádnou nemá).
    """
    template = (
        db.query(ESLTemplate)
        .filter(
            ESLTemplate.tenant_id == tenant_id,
            ESLTemplate.is_active.is_(True),
            ESLTemplate.role == TemplateRole.BASIC.value,
        )
        .first()
    )
    if template is None:
        return None
    return (
        db.query(ESLTemplateVersion)
        .filter(
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.template_id == template.id,
            ESLTemplateVersion.is_published.is_(True),
        )
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )


def _select_canonical_promo_template_version(db: Session, tenant_id: uuid.UUID) -> ESLTemplateVersion | None:
    """
    PROMO-3A3B AUTO/CAMPAIGN,ERP_PROMOTION bez explicitního `pricing.template_id`:
    tenant smí mít VÍCE aktivních PROMO šablon (zadání bod 4) — deterministický
    kanonický výběr je zdokumentovaná politika: `template.created_at ASC`, pak
    `template.id ASC` (tie-break), a teprve mezi kandidáty, kteří MAJÍ aspoň
    jednu publikovanou verzi (JOIN), aby "nejstarší" nikdy neznamenalo "nejstarší
    nepoužitelná". Vrací nejvyšší publikovanou verzi vybrané šablony. Žádný nový
    DB sloupec pro "výchozí PROMO šablonu" — zadání to výslovně zakazuje.
    """
    template = (
        db.query(ESLTemplate)
        .join(ESLTemplateVersion, ESLTemplateVersion.template_id == ESLTemplate.id)
        .filter(
            ESLTemplate.tenant_id == tenant_id,
            ESLTemplate.is_active.is_(True),
            ESLTemplate.role == TemplateRole.PROMO.value,
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.is_published.is_(True),
        )
        .order_by(ESLTemplate.created_at.asc(), ESLTemplate.id.asc())
        .first()
    )
    if template is None:
        return None
    return (
        db.query(ESLTemplateVersion)
        .filter(
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.template_id == template.id,
            ESLTemplateVersion.is_published.is_(True),
        )
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )


def _resolve_campaign_template_version(
    db: Session, tenant_id: uuid.UUID, template_id: uuid.UUID,
) -> ESLTemplateVersion | None:
    """
    PROMO-3A3B: explicitní `pricing.template_id` z manuální kampaně (bod 4/7
    zadání) je použitelný JEN pokud šablona patří `tenant_id`, je aktivní,
    `role == PROMO` A má publikovanou verzi — pak její nejvyšší publikovaná
    verze. Jinak None (volající padá na kanonickou PROMO šablonu) — NIKDY
    cross-tenant render, NIKDY jiná role (např. omylem vybraná BASIC šablona).
    """
    return (
        db.query(ESLTemplateVersion)
        .join(ESLTemplate, ESLTemplate.id == ESLTemplateVersion.template_id)
        .filter(
            ESLTemplate.id == template_id,
            ESLTemplate.tenant_id == tenant_id,
            ESLTemplate.is_active.is_(True),
            ESLTemplate.role == TemplateRole.PROMO.value,
            ESLTemplateVersion.tenant_id == tenant_id,
            ESLTemplateVersion.is_published.is_(True),
        )
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )


def _select_auto_template_version(
    db: Session, tenant_id: uuid.UUID, pricing: EffectivePricing,
) -> ESLTemplateVersion | None:
    """
    AUTO režim (zadání bod 3B): zařízení nemá (použitelnou) vlastní
    `assigned_template_id`. `pricing.promo_active` — JEDNOU vyřešené v
    `resolve_effective_pricing`, ne znovu tady — rozhoduje BASIC/PROMO výběr.
    """
    if not pricing.promo_active:
        return _select_canonical_basic_template_version(db, tenant_id)

    if pricing.template_id is not None:
        explicit = _resolve_campaign_template_version(db, tenant_id, pricing.template_id)
        if explicit is not None:
            return explicit
        logger.warning(
            "Tenant %s: kampaň %s odkazuje na nepoužitelnou šablonu %s (neexistuje, není "
            "aktivní, patří jinému tenantu, nebo role != PROMO) — použije se kanonická PROMO šablona",
            tenant_id, pricing.campaign_id, pricing.template_id,
        )

    return _select_canonical_promo_template_version(db, tenant_id)


def select_template_version(
    db: Session, tenant_id: uuid.UUID, device: ESLDevice, pricing: EffectivePricing,
) -> ESLTemplateVersion | None:
    """
    PROMO-3A3B: JEDINÉ místo rozhodování o šabloně pro `process_job_item`
    (zadání bod 3-7), volané PŘESNĚ JEDNOU za pokus, nad JIŽ vyřešeným `pricing`.

    FIXED (`device.assigned_template_id != NULL`): zachovává PROMO-3A0 tenant +
    active + published validaci (`_get_assigned_template_version`) — pokud je
    přiřazená šablona platná, použije se VŽDY, bez ohledu na BASE/CAMPAIGN/ERP
    stav (jen layout je fixní; cena/viditelnost zůstávají promo-aware přes
    `pricing`, který `render_template` dostane beze změny).

    Pokud přiřazená šablona NENÍ použitelná (neexistuje / neaktivní / cizí
    tenant / bez publikované verze), fallback NENÍ arbitrární "nejstarší
    publikovaná šablona tenantu" (to byl PROMO-3A0 `_get_default_template_version`
    — vznikl PŘED zavedením rolí šablon a mohl by omylem vrátit PROMO šablonu
    pro BASE stav nebo naopak). Místo toho spadne na STEJNÝ AUTO (role-based)
    výběr, jaký by dostalo zařízení bez vlastní šablony, podle AKTUÁLNÍHO
    `pricing` (zadání bod 5): BASE -> BASIC, CAMPAIGN/ERP_PROMOTION -> PROMO
    (případně kampaní vybraná PROMO šablona). Nikdy promo->BASIC ani BASE->PROMO
    (zadání bod 6) — to by buď skrylo AKCE layout při aktivní promo ceně, nebo
    naopak ukázalo promo layout bez skutečné slevy.
    """
    if device.assigned_template_id:
        fixed = _get_assigned_template_version(db, tenant_id, device.assigned_template_id)
        if fixed is not None:
            return fixed
        logger.warning(
            "ESL %s: přiřazená šablona %s není použitelná (neexistuje v tenantu, je neaktivní "
            "nebo nemá publikovanou verzi) — použije se kanonická šablona podle aktuální ceny/promoce",
            device.id, device.assigned_template_id,
        )

    return _select_auto_template_version(db, tenant_id, pricing)


def resolve_applied_background(display_colors, requested_background: str | None) -> str:
    """
    PROMO-3A3B bod 8 zadání: čistá funkce requested -> applied pozadí podle
    DEKLAROVANÝCH schopností zařízení (`ESLDevice.display_colors`, např.
    `["black", "white"]`) — nikdy nezapisuje/nemutuje device ani kampaň.

    WHITE je vždy bezpečné (BASE i ERP_PROMOTION vždy žádají WHITE, viz
    `pricing_service.resolve_effective_pricing`). YELLOW/RED se použijí JEN
    pokud je zařízení samo deklaruje (case-insensitive porovnání — simulator
    seed dnes zapisuje lowercase `"black"/"white"`, ale nic v zadání negarantuje
    velikost písmen budoucích dat). Nepodporované YELLOW/RED se potichu (ale
    volajícím zalogovaně, viz `process_job_item`) degraduje na WHITE — cenová
    aktualizace kvůli tomu NIKDY neselže.
    """
    requested = (requested_background or CampaignBackground.WHITE.value).strip().upper()
    if requested == CampaignBackground.WHITE.value:
        return CampaignBackground.WHITE.value

    declared = {str(c).strip().upper() for c in (display_colors or [])}
    if requested == CampaignBackground.YELLOW.value and "YELLOW" in declared:
        return CampaignBackground.YELLOW.value
    if requested == CampaignBackground.RED.value and "RED" in declared:
        return CampaignBackground.RED.value
    return CampaignBackground.WHITE.value


def drop_stale_legacy_in_sync(device: ESLDevice) -> None:
    """Kompatibilní sync_status nesmí zůstat IN_SYNC, když stav displeje IN_SYNC není (jen dolů;
    nahoru ho smí posunout výhradně potvrzený readback v confirm_device_state)."""
    if device.sync_status == SyncStatus.IN_SYNC and device.display_sync_state != DisplaySyncState.IN_SYNC.value:
        device.sync_status = SyncStatus[legacy_sync_status(device.display_sync_state)]


@dataclass
class DeviceObservation:
    """
    Připravený nezávislý dotaz na JEDNO zařízení (8A-2B-6). Vzniká v session (`begin_device_observation`),
    `query()` se volá až PO skončení její transakce — bez řádkového zámku zařízení. Nese jen to, co je
    potřeba k rozpoznání zastaralého výsledku: desired verzi a čas, kdy dotaz začal.
    """
    device_id: uuid.UUID
    desired_version: int
    started_at: datetime
    prepared: PreparedIO | None
    blocked: QueryResult | None  # trasa je administrativně zablokovaná: hardware se neosloví

    def query(self) -> QueryResult:
        self.started_at = datetime.now(timezone.utc)  # příprava mohla proběhnout dřív (dávka pollu)
        return self.blocked if self.prepared is None else self.prepared.query(fresh=True)


def begin_device_observation(device: ESLDevice) -> DeviceObservation:
    try:
        prepared, blocked = prepare_device_io(device), None
    except HardwareConfigurationError as error:
        prepared, blocked = None, blocked_query_result(device, error)
    return DeviceObservation(device.id, device.desired_version or 0, datetime.now(timezone.utc), prepared, blocked)


_READ_OPEN_SEND = object()   # `open_send` nepředán: rozpracované odeslání si funkce přečte sama


def open_display_sends(db: Session, device_ids: list) -> dict:
    """8A-SCALE-1G: otevřená SET_DISPLAY operace (status, submitted_at) pro více zařízení JEDNÍM dotazem — totéž, co
    `_send_in_flight` čte po jednom zařízení. Zařízení bez otevřené operace v mapě chybí."""
    if not device_ids:
        return {}
    rows = (db.query(HardwareOperation.device_id, HardwareOperation.status, HardwareOperation.submitted_at)
            .filter(HardwareOperation.device_id.in_(device_ids),
                    HardwareOperation.kind == HardwareOperationKind.SET_DISPLAY.value,
                    HardwareOperation.status.notin_(TERMINAL_STATUSES)).all())
    out: dict = {}
    for row in rows:
        out.setdefault(row.device_id, row)
    return out


def _send_in_flight(db: Session, device: ESLDevice, observation: DeviceObservation | None,
                    open_send=_READ_OPEN_SEND) -> bool:
    """Probíhá (nebo po začátku dotazu proběhlo) odeslání obsahu na zařízení? Pak readback pořízený
    PŘED ním nic neříká o tom, co displej zobrazuje teď. `open_send` = otevřená SET_DISPLAY operace zařízení
    (status, submitted_at) nebo None, přečtená volajícím pod zámkem zařízení (`open_display_sends`)."""
    if open_send is _READ_OPEN_SEND:
        row = (db.query(HardwareOperation.status, HardwareOperation.submitted_at)
               .filter(HardwareOperation.device_id == device.id,
                       HardwareOperation.kind == HardwareOperationKind.SET_DISPLAY.value,
                       HardwareOperation.status.notin_(TERMINAL_STATUSES)).first())
    else:
        row = open_send
    if row is None:
        return False
    if row.status in (OperationStatus.DISPATCHING.value, OperationStatus.SUBMITTED.value):
        return True
    return observation is not None and row.submitted_at is not None and row.submitted_at >= observation.started_at


def confirm_device_state(
    db: Session, device: ESLDevice, *, user_id: uuid.UUID | None = None, emit_mismatch: bool = True,
    active_events: dict | None = None, observed: tuple[DeviceObservation, QueryResult] | None = None,
    open_send=_READ_OPEN_SEND,
) -> None:
    """
    Vynutí nezávislý readback a AŽ NA JEHO ZÁKLADĚ zapíše potvrzený obsah (viz `apply_device_observation`).

    8A-2B-6 — dotaz na hardware NIKDY neběží v otevřené transakci:
    - `observed=(pozorování, výsledek)`: volající (poll) už dotaz provedl mimo transakci a drží
      řádkový zámek zařízení; tady se výsledek jen zapíše,
    - bez `observed`: funkce si dotaz připraví, UKONČÍ transakci volajícího (commit — rozpracované
      změny volajícího se tím zapíšou), zeptá se hardware a zařízení znovu zamkne (`FOR UPDATE`).
      Po návratu drží volající zámek zařízení a commituje sám, stejně jako dřív.
    Běžné aplikační cesty tuto druhou variantu nepoužívají (poll předává `observed`, ruční
    refresh-status a ověření po odeslání jdou přes HardwareOperation); zůstává pro nástroje a testy.
    """
    if observed is None:
        observation = begin_device_observation(device)
        device_id = device.id
        db.commit()
        status_result = observation.query()
        device = db.query(ESLDevice).filter(ESLDevice.id == device_id).populate_existing().with_for_update(key_share=True).one_or_none()
        if device is None:
            return
    else:
        observation, status_result = observed
    apply_device_observation(
        db, device, status_result, observation=observation, user_id=user_id, emit_mismatch=emit_mismatch,
        active_events=active_events, open_send=open_send,
    )


def apply_device_observation(
    db: Session, device: ESLDevice, status_result: QueryResult, *, observation: DeviceObservation | None = None,
    user_id: uuid.UUID | None = None, emit_mismatch: bool = True, active_events: dict | None = None,
    own_operation: bool = False, open_send=_READ_OPEN_SEND,
) -> None:
    """
    Zapíše výsledek čerstvého dotazu: potvrzený obsah (display_state: confirmed_fingerprint /
    confirmation_level / display_sync_state) a z něj projekci do sync_status a actual_price (viz
    hlavička modulu). Jediné místo, které tato pole z readbacku zapisuje — pro poll, ruční
    refresh-status (VERIFY operace) i ověření po odeslání obsahu. Volající drží řádkový zámek
    zařízení; funkce nevolá hardware a necommituje.

    Dotaz NIC nerenderuje a desired stav nemění (žádná verze ani desired_changed_at). Nedosažitelné
    zařízení a zablokovaná konfigurace o obsahu nic neříkají: mění se jen sync_status (UNKNOWN) a
    status, potvrzený obsah i display_sync_state zůstávají.

    ZASTARALÝ VÝSLEDEK (8A-2B-6): dotaz běžel bez zámku, takže se desired obsah mohl mezitím změnit
    (`observation.desired_version`), nebo se právě odesílá nový obsah. Takový důkaz o obsahu se
    NEzapíše (telemetrie a dosažitelnost ano) — starý readback nesmí novému záměru přiřknout DRIFT
    ani IN_SYNC. `own_operation=True` = dotaz je ověřovací krok samotné SET_DISPLAY operace.

    Potvrdí-li pozorování obsah, na který čeká otevřená SET_DISPLAY operace (ACCEPTED /
    VERIFY_REQUIRED / RETRY_WAIT téže desired verze), operace se uzavře jako CONFIRMED a výsledek se
    promítne do čekajících položek jobů (opožděné potvrzení přes poll).

    RECOVERY-2 incident lifecycle (nic z toho nekomituje — commit dělá volající):
    - IN_SYNC readback (potvrzený obsah == desired) je spolehlivý důkaz nápravy ->
      automaticky vyřeší otevřený PRICE_MISMATCH i UPDATE_FAILED tohoto zařízení
      (i když shodu potvrdí až pozdější polling, ne update job samotný).
    - `emit_mismatch=False` (process_job_item hned po PŘIJATÉM příkazu): neshoda
      v tu chvíli typicky znamená jen probíhající EPD refresh, ne incident.
      PRICE_MISMATCH vznikne až z nezávislého následného readbacku (polling /
      ruční refresh-status), pokud neshoda trvá.

    PERF-2A `active_events` (volitelné, jen `app.worker.poll_one_device`): dict otevřených
    incidentů zařízení načtený JEDNÍM dotazem (`find_active_events`) pod device zámkem. Rozhodnutí
    jsou identická — resolve jen existujícího otevřeného PRICE_MISMATCH/UPDATE_FAILED, PRICE_MISMATCH
    se nezakládá, pokud otevřený už existuje (= co by vrátil dedupe v `emit_event`). Dict se
    průběžně aktualizuje. None = původní samostatné lookupy.
    """
    if is_configuration_block(status_result):
        # 8A-2B-4: hardware se vůbec neoslovil (vypnutá connection/gateway, nenavázané zařízení).
        # Není to offline ani chyba zařízení — jen nelze nic potvrdit; ostatní stav se nemění.
        device.sync_status = SyncStatus.UNKNOWN
        return

    device.battery_percentage = status_result.battery_percentage
    device.signal_strength = status_result.signal_strength
    if status_result.last_seen:
        device.last_seen = status_result.last_seen

    if status_result.device_status == "OFFLINE":
        device.status = ESLStatus.OFFLINE
        device.sync_status = SyncStatus.UNKNOWN  # bez spojení nelze potvrdit obsah
        return

    device.status = (
        ESLStatus[status_result.device_status] if status_result.device_status in ESLStatus.__members__ else ESLStatus.UNKNOWN
    )

    # 8A-2B-5: potvrzení obsahu = normalizovaný otisk z readbacku proti desired otisku.
    evidence = status_result.content
    fingerprint = evidence.content_fingerprint if evidence is not None else None

    stale = observation is not None and observation.desired_version != (device.desired_version or 0)
    if (not stale and not own_operation and fingerprint is not None and fingerprint != device.desired_fingerprint
            and not evidence.pending
            and device.display_sync_state in (DisplaySyncState.PENDING.value, DisplaySyncState.UNCONFIRMED.value)):
        # Jeden dotaz navíc jen u neshody na zařízení s rozpracovaným doručením (ne u každého pollu).
        stale = _send_in_flight(db, device, observation, open_send)
    if stale:
        return  # důkaz o obsahu je starší než současný záměr — rozhodne až další dotaz
    was_in_sync = device.display_sync_state == DisplaySyncState.IN_SYNC.value

    if fingerprint is not None:
        apply_confirmation_evidence(
            device, fingerprint=fingerprint, level=status_result.confirmation_level,
            required=required_confirmation_level_of(device), observed_at=datetime.now(timezone.utc),
            pending=bool(evidence.pending),
        )
    elif status_result.outcome_class is OutcomeClass.CONFIRMED and status_result.reachable is not False:
        apply_missing_evidence(device)

    in_sync = device.display_sync_state == DisplaySyncState.IN_SYNC.value
    if fingerprint is None and not in_sync:
        # Žádný srovnatelný důkaz (zařízení nic nezobrazilo / provider obsah doložit neumí).
        device.sync_status = SyncStatus.UNKNOWN
        return

    device.sync_status = SyncStatus[legacy_sync_status(device.display_sync_state)]

    if in_sync:
        # Potvrzen přesně desired obsah -> kompatibilní projekce ceny (viz hlavička modulu).
        device.actual_price = device.desired_price
        # Nezávislý readback teď potvrzuje, že zařízení je v pořádku — jakákoliv
        # dřívější chyba (typicky z předchozího neúspěšného update jobu, viz
        # offline recovery scénář) už není relevantní. NEMAŽE se tím historie
        # FAILED jobů/items (ty mají vlastní `last_error` sloupec na úrovni
        # ESLUpdateJobItem) — čistí se jen aktuální "poslední známá chyba
        # zařízení" zobrazovaná na kartě ESL.
        device.last_error = None
        for event_type in ("PRICE_MISMATCH", "UPDATE_FAILED"):
            if active_events is None:
                resolve_active_event(
                    db, tenant_id=device.tenant_id, event_type=event_type,
                    entity_type="ESLDevice", entity_id=str(device.id),
                )
            elif (event := active_events.pop(event_type, None)) is not None:
                resolve_event(db, event, commit=False)
        if not was_in_sync and not own_operation:
            _confirm_operation_from_observation(db, device)
    elif device.sync_status == SyncStatus.OUT_OF_SYNC:
        # PRICE_MISMATCH je historický název incidentu "displej nezobrazuje desired obsah".
        if device.desired_price is not None and emit_mismatch:
            if active_events is not None and "PRICE_MISMATCH" in active_events:
                return  # dedupe: otevřený PRICE_MISMATCH už existuje (emit_event by vrátil ten)
            # active_events = otevřené incidenty přečtené pod zámkem zařízení: dedupe dotaz by vrátil totéž.
            event = notify_price_mismatch(
                db, tenant_id=device.tenant_id, device_id=str(device.id), hardware_id=device.hardware_id,
                desired=float(device.desired_price), actual=device.actual_price, dedupe=active_events is None,
            )
            if active_events is not None:
                active_events["PRICE_MISMATCH"] = event


def has_pending_update_job(
    db: Session, *, tenant_id: uuid.UUID, device_id: uuid.UUID, now: datetime | None = None,
) -> bool:
    """
    True, pokud pro DANÉ zařízení existuje alespoň jedna genuinně pending
    ESLUpdateJobItem (viz `_pending_item_filter`) — stejná definice jako
    `get_pending_update_device_query` výše, jen zúžená na jedno zařízení.
    Toto je idempotency kontrola pro `reconcile_device_after_recovery` níže:
    dokud na zařízení běží/čeká jakýkoliv update job (manuální i
    automatický), reconciliace pro něj nesmí vytvořit DALŠÍ (duplicitní) job.

    PROMO-2.1: stale RETRYING item (next_retry_at, resp. zpětně kompatibilně
    updated_at, starší než `STALE_RETRY_GRACE`) už zařízení NEblokuje —
    `_pending_item_filter` ho nepočítá jako pending, takže reconciliace může
    bezpečně vytvořit nový job, i kdyby `recover_stale_retrying_items`
    (sweeper) ten konkrétní item ještě nestihl fyzicky finalizovat.
    """
    now = now or datetime.now(timezone.utc)
    return (
        db.query(ESLUpdateJobItem.id)
        .filter(
            ESLUpdateJobItem.tenant_id == tenant_id,
            ESLUpdateJobItem.esl_device_id == device_id,
            _pending_item_filter(now),
        )
        .first()
        is not None
    )


def pending_update_device_ids(
    db: Session, *, tenant_id: uuid.UUID, device_ids: list[uuid.UUID], now: datetime | None = None,
) -> set[uuid.UUID]:
    """8A-SCALE-1F: hromadná varianta `has_pending_update_job` — zařízení z `device_ids`, která mají aspoň jednu
    pending položku (stejná definice `_pending_item_filter`). Jeden dotaz místo jednoho na zařízení."""
    now = now or datetime.now(timezone.utc)
    rows = (
        db.query(ESLUpdateJobItem.esl_device_id)
        .filter(
            ESLUpdateJobItem.tenant_id == tenant_id,
            ESLUpdateJobItem.esl_device_id.in_(device_ids),
            _pending_item_filter(now),
        )
        .distinct()
        .all()
    )
    return {row[0] for row in rows}


def reconcile_device_after_recovery(
    db: Session, device: ESLDevice, *, stats: dict | None = None,
) -> ESLUpdateJob | None:
    """
    Recovery po návratu zařízení ONLINE po offline výpadku: zařízení bylo
    OFFLINE, mezitím se změnila cena (`desired_price`), update selhal a
    automatický retry se vyčerpal (FAILED). Když se zařízení později vrátí
    ONLINE, systém ho má sám dosynchronizovat, beze zásahu uživatele.

    Volá se VÝHRADNĚ z `app.worker.poll_device_states`, TĚSNĚ PO
    `confirm_device_state(db, device)` — to už udělalo nezávislý readback a
    přepočítalo `device.status`/`device.sync_status` z AKTUÁLNÍHO stavu
    zařízení. Tato funkce jen na základě VÝSLEDKU toho readbacku rozhodne,
    jestli je potřeba nový resync job.

    Podmínka pro vytvoření resync jobu je přesně: zařízení NENÍ OFFLINE (tj.
    readback proběhl a dá se mu věřit) A `sync_status == OUT_OF_SYNC` (8A-2B-5: projekce
    display_sync_state — displej prokazatelně nezobrazuje desired obsah, doručení selhalo nebo
    nebylo potvrzeno; cena o tom nerozhoduje) A `desired_price` je vůbec
    nastaven (zařízení má přiřazený produkt). ŽÁDNÁ speciální detekce
    "přechodu OFFLINE→ONLINE" není potřeba: `confirm_device_state` u OFFLINE
    zařízení VŽDY nastaví `sync_status = UNKNOWN`, takže OFFLINE zařízení touto
    podmínkou nikdy neprojde (multi-device bezpečnost — zařízení, které
    zůstává OFFLINE, se touto funkcí nikdy nedotkne). Pokud readback potvrdil
    desired obsah (návrat beze změny obsahu), `confirm_device_state` už nastavilo
    IN_SYNC, takže tato funkce vrátí None bez vytvoření zbytečného jobu.

    DUPLICATE/RACE OCHRANA — BEZ DB migrace/constraintu:
    Nejdřív se zamkne řádek ZAŘÍZENÍ (`SELECT ... FOR UPDATE`), stejný vzor,
    jaký už v tomto souboru/workeru používají `retry_job_item` a
    `process_esl_update_job_item_task` pro item-level race. Podmínky výše se
    PO ZÍSKÁNÍ ZÁMKU ověří ZNOVU nad čerstvě načteným řádkem
    (`populate_existing`) — mezi prvním čtením (v `poll_device_states`, před
    zámkem) a získáním zámku mohl stav zařízení mezitím změnit jiný proces.
    Teprve POTOM se zkontroluje `has_pending_update_job` a případně vytvoří
    nový job přes `create_update_job` — zámek, kontrola i insert jobu/items
    proběhnou v JEDNÉ databázové transakci, kterou `create_update_job` na
    konci commitne (a tím zámek uvolní). Druhý souběžný běh reconciliace nad
    STEJNÝM zařízením na `with_for_update()` počká, až první běh commitne, a
    při svém opakovaném ověření už buď uvidí `has_pending_update_job == True`
    (nový job je teď QUEUED), nebo (pokud první běh mezitím i job zpracoval a
    ten uspěl) uvidí `sync_status == IN_SYNC` — v obou případech vrátí None,
    žádný druhý (duplicitní) recovery job nevznikne.

    Samotné ZPRACOVÁNÍ vytvořeného jobu (`process_update_job`) je záměrně MIMO
    tuto funkci a MIMO zámek — volá ho až `poll_device_states` po návratu z
    této funkce, přesně stejnou cestou, jakou prochází manuální i naplánovaný
    update. Žádný speciální paralelní update mechanismus jen pro recovery.

    Proč NENÍ potřeba DB constraint/migrace: řádkový zámek nad `esl_devices`
    pokrývá přesně tu hrozbu, o kterou tu jde (dva souběžné běhy PERIODICKÉ
    reconciliace nad stejným zařízením) — ne obecně "libovolné dva procesy
    kdykoliv vytvářející joby pro totéž zařízení" (to by zahrnovalo i souběžný
    manuální update, který touto funkcí vůbec neprochází). Přidání DB
    constraintu (např. partial unique index zajišťující nejvýš jeden
    nedokončený job na zařízení) by tuto obecnější garanci posílilo, ale
    vyžadovalo by Alembic migraci a širší zásah do `create_update_job`
    (používaného i mimo reconciliaci) — mimo rozsah tohoto minimálního
    opatření, proto se teď nedělá.
    """
    if device.status == ESLStatus.OFFLINE:
        return None
    if device.sync_status != SyncStatus.OUT_OF_SYNC:
        return None
    if device.desired_price is None:
        return None

    locked_device = (
        db.query(ESLDevice)
        .filter(ESLDevice.id == device.id)
        .populate_existing()
        .with_for_update(key_share=True)
        .first()
    )
    if locked_device is None:
        db.rollback()
        return None

    if (
        locked_device.status == ESLStatus.OFFLINE
        or locked_device.sync_status != SyncStatus.OUT_OF_SYNC
        or locked_device.desired_price is None
    ):
        db.rollback()
        return None

    if has_pending_update_job(db, tenant_id=locked_device.tenant_id, device_id=locked_device.id):
        db.rollback()
        return None

    if delivery_backoff_active(locked_device, datetime.now(timezone.utc)):
        if locked_device.delivery_backoff_reason == DELIVERY_OFFLINE_REASON:
            # PERF-3-FIX-02B: backoff vznikl nedosažitelností, ale čerstvý readback (volající — poll / ruční
            # refresh — ho provedl těsně předtím; OFFLINE zařízení se sem nedostane, viz kontrola výše) ukazuje
            # zařízení zpět online -> okamžitý pokus (OFFLINE -> ONLINE), backoff se ruší ve stejné transakci.
            reset_delivery_backoff(locked_device)
        else:
            # Trvalé odmítnutí dosažitelného zařízení — žádný nový AUTO_RECONCILIATION job do expirace.
            db.rollback()
            if stats is not None:
                stats["recovery_backoff"] = stats.get("recovery_backoff", 0) + 1
            return None

    # RECOVERY-2 PREFLIGHT (pod STEJNÝM device zámkem, po pending kontrole — žádný
    # nový locking): read-only `resolve_render_decision` nad AKTUÁLNÍM stavem. Pokud
    # skončí deterministickou konfigurační chybou (RenderDecisionFailed — žádný
    # adaptér/síť) IDENTICKOU s poslední terminální chybou zařízení (bez ohledu na
    # reason jobu), nový recovery job by jen zopakoval totéž selhání (dřív: nový
    # job + 3 pokusy + UPDATE_RETRY_EXHAUSTED každých 5 minut). Žádný permanentní
    # flag ani cooldown: každý další polling vyhodnotí živou konfiguraci znovu —
    # po opravě (šablona, produkt, cena, přiřazení) preflight projde, jiná
    # deterministická chyba má jinou zprávu -> právě jeden nový pokus.
    # Přechodné chyby (DEVICE_OFFLINE, UPDATE_REJECTED, timeout, unexpected_error)
    # sem nepatří — vznikají až v process_job_item, recovery je nadále opakuje.
    product = (
        db.get(Product, locked_device.assigned_product_id) if locked_device.assigned_product_id else None
    )
    if product is not None and product.tenant_id == locked_device.tenant_id:
        try:
            resolve_render_decision(
                db, locked_device.tenant_id, locked_device, product, now=datetime.now(timezone.utc),
            )
        except RenderDecisionFailed as exc:
            if _is_repeated_config_error(
                db, tenant_id=locked_device.tenant_id, device_id=locked_device.id, message=exc.message,
            ):
                db.rollback()
                logger.info(
                    "recovery_suppressed_config_error",
                    extra={
                        "tenant_id": str(locked_device.tenant_id), "device_id": str(locked_device.id),
                        "hardware_id": locked_device.hardware_id, "stage": exc.stage,
                    },
                )
                if stats is not None:
                    stats["recovery_suppressed"] = stats.get("recovery_suppressed", 0) + 1
                return None

    job = create_update_job(
        db, tenant_id=locked_device.tenant_id, device_ids=[locked_device.id],
        requested_by=None, reason="AUTO_RECONCILIATION",
    )

    write_audit_log(
        db, tenant_id=locked_device.tenant_id, action=AuditAction.ESL_UPDATE_REQUESTED,
        entity_type="ESLDevice", entity_id=str(locked_device.id), store_id=locked_device.store_id,
        source="AUTO_RECONCILIATION", system_actor=True,
        details={
            "stage": "recovery_after_offline",
            "desired_price": float(locked_device.desired_price),
            "actual_price": float(locked_device.actual_price) if locked_device.actual_price is not None else None,
            "job_id": str(job.id),
        },
    )
    return job


PROMOTION_LIFECYCLE_REASON = "PROMOTION_LIFECYCLE"
_PRICE_EPSILON = 0.005  # ceny jsou na 2 desetinná místa


_DESIRED_CHUNK = 200


def _release_read(db: Session) -> None:
    """8A-SCALE-1G: výpočet (resolver) mohl líně načíst data — transakce skončí hned, objekty zůstanou odpojené."""
    if db.in_transaction():
        db.expunge_all()
        db.rollback()


def _price_drifted(desired_price, target_price: float) -> bool:
    return desired_price is None or abs(float(desired_price) - target_price) >= _PRICE_EPSILON


@dataclass(frozen=True, slots=True)
class _DeviceRef:
    """Vstup fáze 1 reconciliace cen: jen to, co výpočet driftu potřebuje (8A-SCALE-2F)."""
    id: uuid.UUID
    store_id: uuid.UUID | None
    desired_price: float | None


def reconcile_promotion_prices(
    db: Session, *, now: datetime | None = None, tenant_id: uuid.UUID | None = None, device_ids=None,
) -> dict:
    """
    PROMO-2: stateless reconciliace cen s promocemi. Volá ji periodický Celery task
    `app.worker.reconcile_promotion_prices` (každou minutu) — nesleduje "co se změnilo
    za poslední minutu", jen porovnává CÍLOVOU cenu zařízení s `device.desired_price`,
    takže se zotaví i po vynechané iteraci beatu, po restartu, ruční změně promoce
    v DB, deaktivaci promoce apod.

    Cílová cena = přesně ta z normálního ESL updatu: kanonický `resolve_effective_pricing`
    pro (produkt, prodejna zařízení) — MANUAL kampaň > ERP promoce > BASE, stejná hodnota,
    kterou `process_job_item` zapíše do `desired_price`. PERF-3-FIX-01: dřív se cíl počítal
    jen z ERP promoce (`get_active_promotion` + `_resolve_target_price`) bez kampaní, takže
    zařízení s aktivní kampaní (správně na ceně kampaně) vypadalo jako "drift" a dostávalo
    nový job KAŽDOU minutu donekonečna. Kampaně se načítají hromadně (`prefetch_pricing_inputs`,
    stejný prefetch jako campaign reconciliace), resolver se volá jednou na (produkt, prodejnu).

    RELEVANTNÍ zařízení: aktivní tenant, zařízení s přiřazeným produktem TÉHOŽ
    tenantu, jehož produkt má aspoň jeden řádek `promotions` (i neaktivní/prošlý —
    právě ten může vyžadovat návrat na base cenu). Zařízení produktů, které nikdy
    žádnou promoci neměly, se nikdy nedotknou (žádné vedlejší efekty mimo promoce).
    Produkt s neplatnou základní cenou (<= 0) se přeskočí — takovou cenu nechceme
    automaticky posílat na regály.

    Když `desired_price` != cíl (nebo je None), vznikne standardní update job
    (`create_update_job` + `process_update_job`, reason `PROMOTION_LIFECYCLE`) — stejné
    primitivum jako `propagate_price_change_to_assigned_devices` /
    `reconcile_device_after_recovery`, ale jen pro zařízení, která skutečně driftla
    a nemají rozdělaný update (propagate by zahrnulo všechna zařízení produktu).
    Audit/eventy zapisuje běžná pipeline (ESL_UPDATE_SUCCEEDED/FAILED, source=reason)
    + jeden ESL_UPDATE_REQUESTED (existující enum) s důvodem.

    Idempotence: po zpracování jobu je `desired_price` == cíl, další běh nic nedělá.
    Selhaný/čekající update na offline zařízení se znovu nezakládá — `desired_price`
    už cíl obsahuje a dorovnání řeší stávající retry/recovery.

    DUPLICATE/RACE OCHRANA (bez migrace): stejný vzor jako
    `reconcile_device_after_recovery` — zámek řádků zařízení (`FOR UPDATE`, seřazeně
    dle id kvůli deadlocku), PO zámku znovu ověření driftu nad čerstvými daty a
    `has_pending_update_job` (QUEUED/PROCESSING/RETRYING → přeskočit, např. ruční
    update, ERP sync propagace nebo předchozí běh tohoto tasku).

    Dotazy: 1 dotaz na (zařízení, produkt) relevantních produktů + 1 dotaz resolveru
    na PRODUKT (ne na zařízení; zařízení téhož produktu se seskupí) + pro produkty s
    driftem na každou část (≤ _DESIRED_CHUNK zařízení) 1 zámek + 1 hromadná kontrola rozdělaných updatů
    (`pending_update_device_ids`, 8A-SCALE-1F) + job.
    Nic se nenačítá pro zařízení produktů bez promocí.

    `tenant_id` (volitelné) zúží běh na jeden tenant; produkční task ho nepředává.
    8A-SCALE-1G: `device_ids` (volitelné) zúží kandidáty na tato zařízení — produkční task volá funkci po částech
    zařízení řízených změnami (`app/services/incremental_jobs.py`). Vstupy se načtou v krátké transakci, ORM objekty
    se odpojí a výpočet resolveru běží MIMO transakci; zápis (fáze 2) jde po částech jako dřív.
    Vrací JSON-serializovatelná počítadla.
    """
    now = now or datetime.now(timezone.utc)
    result = {
        "products_checked": 0, "devices_checked": 0, "devices_drifted": 0, "devices_updated": 0,
        "jobs_created": 0, "skipped_pending": 0, "skipped_invalid_price": 0, "skipped_backoff": 0, "errors": 0,
    }

    # 8A-SCALE-1G: čtení a výpočet (fáze 1) ve VLASTNÍ session — výpočet běží mimo transakci a objekty volajícího
    # se neodpojí; zápis (fáze 2) jde přes session volajícího jako dřív.
    from app.db.session import SessionLocal, engine

    # 8A-SCALE-2F (ADR 8A-SCALE-2F/4): čtecí session v AUTOCOMMIT — každé čtení fáze 1 je samo transakcí (společný
    # snímek není potřeba, ADR 8A-SCALE-1G/12), takže čekání procesu na CPU mezi příkazem a jeho koncem nedrží otevřenou
    # transakci (vývojový běh 2F, S1: mezery 170–350 ms, transakce ~1 s). Fáze 2 jde dál přes session volajícího.
    read = SessionLocal(bind=engine.execution_options(isolation_level="AUTOCOMMIT"))
    try:
        # 8A-SCALE-2F (ADR 8A-SCALE-2F/4): ze zařízení jen sloupce, které výpočet potřebuje (ID, prodejna, desired cena),
        # ne celé ORM objekty — materializace 500 úplných řádků zařízení držela čtecí transakci ~1,1 s (SCALE-2).
        # Fáze 2 zařízení zamyká a čte celá znovu.
        devices = select(ESLDevice.id, ESLDevice.store_id, ESLDevice.desired_price, ESLDevice.assigned_product_id,
                         ESLDevice.tenant_id)
        if tenant_id is not None:
            devices = devices.where(ESLDevice.tenant_id == tenant_id)
        if device_ids is not None:
            # 8A-SCALE-2F (ADR 8A-SCALE-2F/4): část zařízení se čte NEJDŘÍV podle PK (materializované CTE). Bez toho
            # planner vedl dotaz od promovaných produktů přes ix_esl_devices_tenant_assigned_product a ID filtroval
            # až v heapu — 500 zařízení stálo ~28 000 bufferů a pod zátěží S2 1,1–1,5 s (vývojový běh 2F).
            device = devices.where(ESLDevice.id.in_(list(device_ids))).cte("candidate_devices").prefix_with("MATERIALIZED")
        else:
            device = devices.subquery("candidate_devices")
        query = (
            read.query(device.c.id, device.c.store_id, device.c.desired_price, Product)
            .join(Product, and_(Product.id == device.c.assigned_product_id, Product.tenant_id == device.c.tenant_id))
            .join(Tenant, Tenant.id == device.c.tenant_id)
            .filter(
                Tenant.is_active.is_(True),
                exists().where(and_(Promotion.product_id == Product.id, Promotion.tenant_id == Product.tenant_id)),
            )
        )

        by_product: dict[uuid.UUID, tuple[Product, list]] = {}
        for device_id, store_id, desired_price, product in query.all():
            by_product.setdefault(product.id, (product, []))[1].append(_DeviceRef(device_id, store_id, desired_price))
        # 8A-SCALE-1G (ADR 8A-SCALE-1G/12): každé čtení ve VLASTNÍ krátké transakci — pod zátěží (S5) trvala jedna
        # společná čtecí transakce 1,08 s. Fáze 2 vše ověřuje znovu pod zámkem, společný snímek není potřeba.
        _release_read(read)

        # PERF-3-FIX-01: kampaně pro všechny (prodejna, produkt) dvojice jedním hromadným načtením na
        # tenant — resolver pak kampaně nedotazuje per zařízení (stejný prefetch jako campaign reconcile).
        prefetch: PricingPrefetch | None = None
        pairs_by_tenant: dict[uuid.UUID, set[tuple[uuid.UUID, uuid.UUID]]] = {}
        for product, devices in by_product.values():
            for device in devices:
                if device.store_id is not None:
                    pairs_by_tenant.setdefault(product.tenant_id, set()).add((device.store_id, product.id))
        for pair_tenant_id, pairs in pairs_by_tenant.items():
            prefetch = prefetch_pricing_inputs(
                read, pair_tenant_id, pairs, now, prefetch or PricingPrefetch(now=now, valid_store_ids={}, campaign_rows={}, covered=set()),
            )
            _release_read(read)
            # 8A-SCALE-1G: aktivní ERP promoce hromadně — resolver pak nečte promoce po produktech.
            prefetch_promotions(read, pair_tenant_id, prefetch)
            _release_read(read)
        # 8A-SCALE-1G: konec čtecí transakce PŘED výpočtem (odpojené objekty si načtené atributy ponechají).
        read.expunge_all()
        read.rollback()

        # FÁZE 1 (jen čtení): rozhodnout cíl a drift. Do plánu jdou pouze prosté hodnoty,
        # protože commit v další fázi expiruje načtené ORM objekty.
        # plan: (tenant, produkt, {device_id: (store_id, cíl, zdroj, promotion_id, campaign_id)})
        plan: list[tuple[uuid.UUID, uuid.UUID, dict[uuid.UUID, tuple]]] = []
        for product, devices in by_product.values():
            result["products_checked"] += 1
            result["devices_checked"] += len(devices)
            try:
                base_price = Decimal(str(product.base_price))
            except (InvalidOperation, TypeError):
                base_price = None
            if base_price is None or not base_price.is_finite() or base_price <= 0:
                result["skipped_invalid_price"] += len(devices)
                continue

            by_store: dict[uuid.UUID | None, list] = {}
            for device in devices:
                by_store.setdefault(device.store_id, []).append(device)
            targets: dict[uuid.UUID, tuple] = {}
            for store_id, store_devices in by_store.items():
                try:
                    pricing = resolve_effective_pricing(read, product.tenant_id, store_id, product, now=now, prefetch=prefetch)
                except (PricingTenantMismatchError, InvalidBasePriceError):
                    result["skipped_invalid_price"] += len(store_devices)
                    continue
                finally:
                    _release_read(read)
                target_price = float(pricing.effective_price)
                meta = (
                    store_id, target_price, pricing.source,
                    str(pricing.promotion_id) if pricing.promotion_id else None,
                    str(pricing.campaign_id) if pricing.campaign_id else None,
                )
                for device in store_devices:
                    if _price_drifted(device.desired_price, target_price):
                        targets[device.id] = meta
            if targets:
                result["devices_drifted"] += len(targets)
                plan.append((product.tenant_id, product.id, targets))
    finally:
        read.close()

    # 8A-SCALE-1G: zařízení s rozpracovaným updatem se vyřadí JEDNÍM dotazem na tenant ještě před zamykáním (fáze 2 by
    # je pod zámkem přeskočila také — `skipped_pending`; při kontrole pod zámkem se ověří znovu).
    if plan:
        drifted_by_tenant: dict = {}
        for plan_tenant_id, _product_id, targets in plan:
            drifted_by_tenant.setdefault(plan_tenant_id, set()).update(targets)
        busy: set = set()
        try:
            for plan_tenant_id, drifted in drifted_by_tenant.items():
                busy |= pending_update_device_ids(db, tenant_id=plan_tenant_id, device_ids=list(drifted))
        except Exception:  # noqa: BLE001 — předfiltr je jen zkratka; fáze 2 kontroluje pod zámkem a chybu zaloguje po produktu
            logger.exception("promotion_reconciliation_pending_prefilter_failed")
            busy = set()
        db.rollback()
        if busy:
            filtered = []
            for plan_tenant_id, product_id, targets in plan:
                kept = {device_id: meta for device_id, meta in targets.items() if device_id not in busy}
                result["skipped_pending"] += len(targets) - len(kept)
                if kept:
                    filtered.append((plan_tenant_id, product_id, kept))
            plan = filtered

    # FÁZE 2: pro každý produkt zamknout, znovu ověřit, vyloučit rozdělané updaty, založit job;
    # zpracování (inline / async chunky) až hromadně po smyčce.
    created_jobs: list[uuid.UUID] = []
    # 8A-SCALE-1F (ADR 8A-SCALE-1F/8): hromadný zápis požadovaného stavu jde po ČÁSTECH nejvýš _DESIRED_CHUNK zařízení,
    # seřazených podle ID, a zařízení, které právě drží jiná transakce (příprava / finalizace operace, poll), se
    # PŘESKOČÍ (SKIP LOCKED) — reconciliace je bezstavová a vezme ho příští minutu. Transakce tak nikdy nečeká na
    # řádek zařízení, zatímco sama drží desítky jiných (řetěz čekání přes 1 s ze SCALE-1).
    chunks = [
        (product_tenant_id, product_id, targets, device_ids[start:start + _DESIRED_CHUNK])
        for product_tenant_id, product_id, targets in plan
        for device_ids in [sorted(targets, key=str)]
        for start in range(0, len(device_ids), _DESIRED_CHUNK)
    ]
    for product_tenant_id, product_id, targets, device_ids in chunks:
        promotion_id = next((meta[3] for meta in targets.values() if meta[3]), None)
        try:
            locked = (
                db.query(ESLDevice)
                .filter(ESLDevice.id.in_(device_ids), ESLDevice.tenant_id == product_tenant_id)
                .order_by(ESLDevice.id)
                .populate_existing()
                .with_for_update(key_share=True, skip_locked=True)
                .all()
            )
            if len(locked) < len(device_ids):
                result["skipped_locked"] = result.get("skipped_locked", 0) + len(device_ids) - len(locked)
            # 8A-SCALE-1F (závazný běh 100 000): kontrola rozdělaných updatů JEDNÍM dotazem pro celou část (dříve
            # dotaz na každé zařízení = až 200 příkazů, po které transakce držela zámky až 200 řádků zařízení —
            # odeslání čekalo na řádek 2,1 s). Stejná kanonická definice (_pending_item_filter), dál pod zámkem.
            pending = pending_update_device_ids(
                db, tenant_id=product_tenant_id, device_ids=[device.id for device in locked],
            ) if locked else set()
            ready: list[tuple[uuid.UUID, uuid.UUID | None, float | None, tuple]] = []
            for device in locked:
                meta = targets[device.id]
                if (device.assigned_product_id != product_id or device.store_id != meta[0]
                        or not _price_drifted(device.desired_price, meta[1])):
                    continue  # mezitím dorovnal / přesunul jiný proces (cíl spočítán pro původní prodejnu)
                if device.id in pending:
                    result["skipped_pending"] += 1
                    continue
                if delivery_backoff_active(device, now):
                    # PERF-3-FIX-02B: delivery backoff — cíl se po expiraci spočítá znovu (nejnovější cena).
                    result["skipped_backoff"] += 1
                    continue
                ready.append((
                    device.id, device.store_id,
                    float(device.desired_price) if device.desired_price is not None else None, meta,
                ))
            if not ready:
                db.rollback()
                continue

            job = create_update_job(
                db, tenant_id=product_tenant_id, device_ids=[device_id for device_id, _, _, _ in ready],
                requested_by=None, reason=PROMOTION_LIFECYCLE_REASON,
            )
            for device_id, store_id, previous_desired, meta in ready:
                write_audit_log(
                    db, tenant_id=product_tenant_id, action=AuditAction.ESL_UPDATE_REQUESTED,
                    entity_type="ESLDevice", entity_id=str(device_id), store_id=store_id,
                    source=PROMOTION_LIFECYCLE_REASON, system_actor=True,
                    details={
                        "stage": "promotion_lifecycle", "previous_desired_price": previous_desired,
                        "target_price": meta[1], "pricing_source": meta[2], "promotion_id": meta[3],
                        "campaign_id": meta[4], "job_id": str(job.id),
                    },
                )
            created_jobs.append(job.id)  # PERF-2C: zpracování hromadně po smyčce (dispatch_update_jobs)
            result["jobs_created"] += 1
            result["devices_updated"] += len(ready)
        except Exception:  # noqa: BLE001 — jeden produkt nesmí zastavit reconciliaci ostatních
            logger.exception(
                "promotion_reconciliation_product_failed",
                extra={
                    "tenant_id": str(product_tenant_id), "product_id": str(product_id),
                    "promotion_id": promotion_id, "device_ids": [str(d) for d in device_ids],
                },
            )
            db.rollback()
            result["errors"] += 1
    if created_jobs:
        result["dispatch"] = dispatch_update_jobs(db, created_jobs)
    return result


# =====================================================================================
# PROMO-3A4 / PROMO-3A4B: sdílený render-state decision helper.
#
# `reconcile_promotion_prices` (PROMO-2, výše) sleduje jen CENOVÝ drift proti
# legacy ERP `Promotion` — nikdy nevěděl o `PromotionCampaign` a nezachytí
# situace, kde se RENDER (pozadí, šablona, display_options, original price
# viditelnost, ...) změní BEZE ZMĚNY CENY (zadání bod 2, příklady: yellow->red
# při stejné ceně, template v1->v2, campaign template_id edit, display_options
# edit). Proto sleduje DESIRED vs. APPLIED **render state** (fingerprint), ne
# jen cenu.
#
# PROMO-3A4B bod 1: `resolve_render_decision` níže je JEDINÉ místo v aplikaci,
# které z (device, product, now) odvodí EffectivePricing + vybranou šablonu +
# aplikované pozadí + render fingerprint. Dřív `process_job_item` a
# reconciliace (`compute_expected_render_state`) volaly TYTÉŽ kanonické
# funkce (`resolve_effective_pricing` -> `select_template_version` ->
# `resolve_applied_background` -> `build_render_fingerprint`) ve dvou
# nezávislých, ručně synchronizovaných kopiích stejné sekvence — funkčně
# identické, ale strukturálně dvě místa, která by se při budoucí úpravě
# jednoho z nich mohla tiše rozejít. Teď obě volají TUTO JEDINOU
# implementaci, takže invariant "stejný DB stav + stejný device/product/now
# => stejný fingerprint z obou volajících" je vynucený sdíleným kódem, ne
# jen shodou dvou ručně psaných argumentových sekvencí.
# =====================================================================================


class RenderDecisionFailed(Exception):
    """
    Řízené (ne neočekávané) selhání `resolve_render_decision` — NIKDY se
    nepoužívá pro skutečné selhání doručení na zařízení (to řeší
    `process_job_item` samo, AŽ PO úspěšném `resolve_render_decision`, viz
    `command_rejected`/`unexpected_error` větve). Nese `stage` (stejné
    hodnoty jako dřív v `process_job_item` audit detailech:
    "pricing_resolution_failed" / "no_template_available"), hotovou
    `message` (identická s tím, co by se dřív zapsalo do `item.last_error`)
    a `pricing` — vyplněné JEN pokud pricing resolution prošla, ale chyběla
    šablona (volající potřebuje `pricing.effective_price` pro
    `device.desired_price`, stejně jako původní kód dělal PŘED kontrolou
    šablony).
    """

    def __init__(self, stage: str, message: str, pricing: EffectivePricing | None = None):
        super().__init__(message)
        self.stage = stage
        self.message = message
        self.pricing = pricing


def resolve_render_decision(
    db: Session, tenant_id: uuid.UUID, device: ESLDevice, product: Product, *, now: datetime,
    template_cache: dict | None = None, pricing_cache: dict | None = None, prefetch: PricingPrefetch | None = None,
) -> tuple[EffectivePricing, ESLTemplateVersion, str, str]:
    """
    JEDINÉ místo, které rozhoduje EffectivePricing + šablonu + aplikované
    pozadí + render fingerprint pro (device, product, now) — volané jak
    `process_job_item` (execution, k tomu navíc `render_template`/adaptér),
    tak Campaign lifecycle reconciliací (`_reconcile_one_device_render_state`,
    preview BEZ renderování bitmapy a BEZ adaptéru — `build_render_fingerprint`
    bitmapu nepotřebuje). Vrací
    `(pricing, template_version, background_applied, fingerprint)`.

    Řízené selhání (cizí tenant/store, neplatná `base_price`, žádná
    použitelná BASIC/PROMO/FIXED šablona) vyhazuje `RenderDecisionFailed` —
    NIKDY nevrací žádnou "fake" hodnotu tiše interpretovatelnou jako shodu
    (zadání PROMO-3A4 bod 18 "nefalšuj fingerprint"). Volající, který chce
    jen "dá se to spočítat, ano/ne" (bez detailu chyby), si
    `RenderDecisionFailed` odchytí sám.
    """
    # PERF-2C: `pricing_cache` (jeden reconciliační běh = jeden `now`) — kanonické rozhodnutí závisí
    # jen na (tenant, produkt, prodejna); zamčená cesta tak znovu použije výsledek předfiltru místo
    # druhého kola dotazů. `prefetch` = hromadně načtené vstupy téhož resolveru (bez vlastní logiky).
    pricing_key = (tenant_id, product.id, device.store_id)
    pricing = pricing_cache.get(pricing_key) if pricing_cache is not None else None
    if pricing is None:
        try:
            pricing = resolve_effective_pricing(db, tenant_id, device.store_id, product, now=now, prefetch=prefetch)
        except (PricingTenantMismatchError, InvalidBasePriceError) as exc:
            raise RenderDecisionFailed("pricing_resolution_failed", str(exc)) from exc
        if pricing_cache is not None:
            pricing_cache[pricing_key] = pricing

    if template_cache is None:
        template_version = select_template_version(db, tenant_id, device, pricing)
    else:
        # PERF-2C: výběr šablony závisí VÝHRADNĚ na (tenant, device.assigned_template_id,
        # pricing.promo_active, pricing.template_id) — viz select_template_version. V rámci jednoho
        # reconciliačního běhu (jeden `now`) je výsledek pro stejný klíč identický.
        key = (tenant_id, device.assigned_template_id, pricing.promo_active, pricing.template_id)
        if key not in template_cache:
            template_cache[key] = select_template_version(db, tenant_id, device, pricing)
        template_version = template_cache[key]
    if template_version is None:
        message = (
            "Zařízení nemá přiřazenou šablonu a tenant nemá žádnou kanonickou "
            f"{'PROMO' if pricing.promo_active else 'BASIC'} publikovanou šablonu. "
            "Vytvořte a publikujte alespoň jednu ESL šablonu s odpovídající rolí."
        )
        raise RenderDecisionFailed("no_template_available", message, pricing=pricing)

    background_applied = resolve_applied_background(device.display_colors, pricing.background)
    fingerprint = build_render_fingerprint(
        product_id=product.id, pricing=pricing, template_version_id=template_version.id,
        background_applied=background_applied, display_options=pricing.display_options,
    )
    return pricing, template_version, background_applied, fingerprint


CAMPAIGN_LIFECYCLE_REASON = "CAMPAIGN_LIFECYCLE"
# 8A-2B-11B: důvody jobu, které znamenají „přepočítej obsah“, ne „pošli znovu“: beze změny obrazu se neodesílá nic.
REFRESH_REASONS = frozenset({"PRICE_COMPLIANCE", "PRODUCT_DATA_CHANGE"})


def _campaign_reconciliation_candidate_device_ids(
    db: Session, *, now: datetime, tenant_id: uuid.UUID | None,
) -> list[uuid.UUID]:
    """
    Candidate superset (zadání bod 10 "REMOVAL PROBLEM" + bod 17
    "PERFORMANCE") — NIKDY "all tenants -> all devices". UNION dvou levných
    dotazů:

    A) zařízení AKTUÁLNĚ pokrytá nějakou EFEKTIVNÍ (`SCHEDULED`,
       `starts_at <= now < ends_at`) Campaign přes store+product membership —
       STEJNÁ časová podmínka jako `pricing_service._resolve_winning_campaign`,
       ale BEZ její priority logiky (žádná druhá "která kampaň vyhrává"
       implementace, zadání bod 8) — jen "je vůbec potenciálně affected".
       Finální rozhodnutí (Campaign vs. ERP vs. Base, i mezi překrývajícími
       se kampaněmi) dělá výhradně `resolve_effective_pricing` uvnitř
       `resolve_render_decision` výše.
    B) zařízení, která MĚLA promo aplikované (`applied_promo = True`) —
       zachytí REMOVAL případ: pokud je store/product z Campaign odebrán,
       zařízení ze setu (A) prostě zmizí, aniž by se kdy vrátilo na svůj
       nový effective stav. Set (B) ho drží jako kandidáta, DOKUD se úspěšně
       nezreconciluje zpátky (typicky na `applied_promo=False`, čímž
       přirozeně vypadne z (B) v příštím běhu).

    Zařízení, která NIKDY nebyla campaign-relevant (`applied_promo` vždy
    `False`, nikdy v žádné Campaign store/product membership) se sem vůbec
    nedostanou — to je mimo scope Campaign lifecycle (initial assign-time
    reconciliace řeší existující `propagate_price_change_to_assigned_devices`/
    assign endpoint, beze změny zde).
    """
    campaign_covered = (
        db.query(ESLDevice.id)
        .join(
            PromotionCampaignStore,
            and_(
                PromotionCampaignStore.store_id == ESLDevice.store_id,
                PromotionCampaignStore.tenant_id == ESLDevice.tenant_id,
            ),
        )
        .join(
            PromotionCampaign,
            and_(
                PromotionCampaign.id == PromotionCampaignStore.campaign_id,
                PromotionCampaign.tenant_id == ESLDevice.tenant_id,
            ),
        )
        .join(
            PromotionCampaignItem,
            and_(
                PromotionCampaignItem.campaign_id == PromotionCampaign.id,
                PromotionCampaignItem.product_id == ESLDevice.assigned_product_id,
                PromotionCampaignItem.tenant_id == ESLDevice.tenant_id,
            ),
        )
        .filter(
            PromotionCampaign.status == CampaignStatus.SCHEDULED.value,
            PromotionCampaign.starts_at <= now,
            PromotionCampaign.ends_at > now,
            ESLDevice.store_id.isnot(None),
            ESLDevice.assigned_product_id.isnot(None),
        )
    )
    previously_promo = db.query(ESLDevice.id).filter(ESLDevice.applied_promo.is_(True))

    if tenant_id is not None:
        campaign_covered = campaign_covered.filter(ESLDevice.tenant_id == tenant_id)
        previously_promo = previously_promo.filter(ESLDevice.tenant_id == tenant_id)

    ids = {row.id for row in campaign_covered.all()}
    ids.update(row.id for row in previously_promo.all())
    return list(ids)


def _is_repeated_campaign_config_error(
    db: Session, *, tenant_id: uuid.UUID, device_id: uuid.UUID, message: str,
) -> bool:
    """
    PROMO-3A4B bod 3 "PERSISTENT CONFIG-ERROR SUPPRESSION" — BEZ nové
    migrace: porovná `message` (hotová deterministická chybová zpráva z
    `RenderDecisionFailed` — čistě funkce tenant/device/product configu,
    žádný timestamp/ID uvnitř) s `last_error` POSLEDNÍHO terminálně
    `FAILED` `ESLUpdateJobItem` tohoto zařízení, jehož job má
    `reason == CAMPAIGN_LIFECYCLE_REASON`. Shoda znamená STEJNOU
    konfigurační chybu jako minule -> volající nesmí založit další
    identický job (žádný "job storm" jednou za minutu donekonečna).

    Záměrně zúženo na CAMPAIGN_LIFECYCLE joby (ne libovolný MANUAL/ERP job
    daného zařízení) — nemá to žádný vliv na PROMO-2
    (`reconcile_promotion_prices`) ani na manuální/ERP retry cesty (zadání
    bod 6 "no second competing lifecycle state machine": suppression žije
    čistě uvnitř Campaign lifecyclu, který jediný smí CAMPAIGN_LIFECYCLE
    joby zakládat).

    Existující FAILED item + jeho `notify_update_failed` event (dedupe,
    existující infra) zůstávají nevyřešené/viditelné, dokud se konfigurace
    neopraví — PRVNÍ detekce vždy projde normální execution+retry+FAILED
    cestou beze změny (žádné tiché skrytí problému, zadání bod 3).
    """
    return _is_repeated_config_error(
        db, tenant_id=tenant_id, device_id=device_id, message=message,
        reasons=(CAMPAIGN_LIFECYCLE_REASON,), latest_terminal_only=False,
    )


def _is_repeated_config_error(
    db: Session, *, tenant_id: uuid.UUID, device_id: uuid.UUID, message: str,
    reasons: tuple[str, ...] | None = None, latest_terminal_only: bool = True,
) -> bool:
    """
    RECOVERY-2: sdílená "stejná deterministická konfigurační chyba jako minule?"
    kontrola (zobecnění PROMO-3A4B `_is_repeated_campaign_config_error`).

    Signatura = hotová deterministická zpráva `RenderDecisionFailed.message`
    (bez času/ID). Zpráva je STAGE-SPECIFICKÁ — `no_template_available` má
    vlastní pevnou šablonu textu (liší se i BASIC vs. PROMO), zprávy
    `pricing_resolution_failed` pocházejí z InvalidBasePrice/PricingTenantMismatch
    — shoda zprávy tedy implikuje shodu (stage, message). `item.last_error`
    FAILED itemu z `process_job_item` nese přesně tuto zprávu.

    - `reasons=None`: bez omezení na `ESLUpdateJob.reason` (recovery — config
      chyba manuálního/campaign/promo jobu je stejná chyba). Tuple = jen tyto
      reasons (Campaign: jen CAMPAIGN_LIFECYCLE, beze změny chování).
    - `latest_terminal_only=True` (recovery): rozhoduje POSLEDNÍ terminální
      (SUCCESS/FAILED) item zařízení — pokud po staré chybě mezitím proběhl
      úspěch, nová epizoda stejné chyby NENÍ potlačena, projde jedním pokusem.
      `False` = původní Campaign sémantika (poslední FAILED item daného reason).
    """
    statuses = (JobStatus.SUCCESS, JobStatus.FAILED) if latest_terminal_only else (JobStatus.FAILED,)
    query = (
        db.query(ESLUpdateJobItem)
        .join(ESLUpdateJob, ESLUpdateJob.id == ESLUpdateJobItem.job_id)
        .filter(
            ESLUpdateJobItem.esl_device_id == device_id,
            ESLUpdateJobItem.tenant_id == tenant_id,
            ESLUpdateJobItem.status.in_(statuses),
        )
    )
    if reasons is not None:
        query = query.filter(ESLUpdateJob.reason.in_(reasons))
    last = query.order_by(ESLUpdateJobItem.updated_at.desc()).first()
    return last is not None and last.status == JobStatus.FAILED and last.last_error == message


def _reconcile_one_device_render_state(
    db: Session, device_id: uuid.UUID, *, now: datetime, created_jobs: list | None = None,
    template_cache: dict | None = None, pricing_cache: dict | None = None,
) -> str:
    """
    Zpracuje JEDEN kandidátský device — voláno výhradně z
    `reconcile_campaign_render_state` níže. Vrací outcome string.

    PROMO-2.1B LOCK ORDERING: `ESLDevice` se zamkne JAKO PRVNÍ (`with_for_update`),
    STEJNÁ konvence jako `reconcile_device_after_recovery`/
    `reconcile_promotion_prices`/PROMO-2.1B sweeper. Díky tomu je tahle funkce
    AUTOMATICKY vzájemně serializovaná se všemi z nich přes tentýž řádek
    `esl_devices` — žádný nový locking mechanismus, žádné dva souběžné
    "executable" update paths pro stejné zařízení (zadání bod 15).

    PROMO-3A4B bod 3/6: suppression check (`_is_repeated_campaign_config_error`)
    běží AŽ PO získání device zámku a AŽ PO `resolve_render_decision` selhání
    — tedy pod stejným zámkem, PŘED jakýmkoliv `create_update_job`, žádný
    nový/konkurenční locking mechanismus.
    """
    # 8A-SCALE-1G: zařízení, které právě drží operace / jiná transakce, se přeskočí (SKIP LOCKED) — vezme ho další
    # běh nebo rolující průchod; minutová úloha tak nikdy nečeká na řádek zařízení.
    locked_device = (
        db.query(ESLDevice)
        .filter(ESLDevice.id == device_id)
        .populate_existing()
        .with_for_update(key_share=True, skip_locked=True)
        .first()
    )
    if locked_device is None:
        db.rollback()
        exists_ = db.query(ESLDevice.id).filter(ESLDevice.id == device_id).first() is not None
        db.rollback()
        return "skipped_locked" if exists_ else "skipped_no_product"

    if locked_device.assigned_product_id is None:
        db.rollback()
        return "skipped_no_product"

    product = db.get(Product, locked_device.assigned_product_id)
    if product is None or product.tenant_id != locked_device.tenant_id:
        db.rollback()
        return "skipped_no_product"

    # `has_pending_update_job` PO získání device zámku — pokud mezitím (PŘED
    # naším zámkem) vznikl/běží jiný job (manuální, PROMO-2, PROMO-2.1B
    # sweeper recovery, i tahle stejná funkce z jiného tenantu/běhu), NESMÍME
    # vytvořit další (zadání bod 15, 18).
    if has_pending_update_job(db, tenant_id=locked_device.tenant_id, device_id=locked_device.id, now=now):
        db.rollback()
        return "skipped_pending"

    if delivery_backoff_active(locked_device, now):
        # PERF-3-FIX-02B: zařízení je v delivery backoffu — žádný NOVÝ automatický job. Nic se neukládá:
        # po expiraci se fingerprint spočítá znovu z NEJNOVĚJŠÍHO stavu kampaně/ceny.
        db.rollback()
        return "skipped_backoff"

    try:
        _pricing, _template_version, _background_applied, expected_fingerprint = resolve_render_decision(
            db, locked_device.tenant_id, locked_device, product, now=now, template_cache=template_cache,
            pricing_cache=pricing_cache,
        )
    except RenderDecisionFailed as exc:
        # PROMO-3A4B bod 3: `resolve_render_decision` selhává VÝHRADNĚ
        # deterministickou pre-execution konfigurační chybou (chybějící
        # šablona, neplatná pricing data) — NIKDY skutečným selháním
        # doručení na zařízení (to se děje AŽ uvnitř `process_job_item`,
        # PO úspěšném `resolve_render_decision`, a tahle funkce to vůbec
        # nevidí). Suppression proto nemůže omylem potlačit retryovatelné
        # network/adaptér selhání (zadání bod 4, 5E).
        if _is_repeated_campaign_config_error(
            db, tenant_id=locked_device.tenant_id, device_id=locked_device.id, message=exc.message,
        ):
            db.rollback()
            return "skipped_config_error_unchanged"

        job = create_update_job(
            db, tenant_id=locked_device.tenant_id, device_ids=[locked_device.id],
            requested_by=None, reason=CAMPAIGN_LIFECYCLE_REASON, refresh=created_jobs is None,
        )
        _process_or_collect(db, job, created_jobs)
        return "jobs_created_config_error"

    if locked_device.applied_fingerprint == expected_fingerprint:
        # Desired == applied -> beze změny, žádný zbytečný update (zadání
        # bod 24 "campaign edit + same effective output").
        db.rollback()
        return "skipped_no_change"

    # Fingerprint se liší od `applied_fingerprint` -> update potřebný.
    # `process_job_item` PŘI EXECUTION znovu vyřeší current state (žádná
    # cena/template se sem neukládá, zadání bod 6) — job jen odstartuje
    # STEJNOU cestu jako manuální/ERP/PROMO-2 update.
    job = create_update_job(
        db, tenant_id=locked_device.tenant_id, device_ids=[locked_device.id],
        requested_by=None, reason=CAMPAIGN_LIFECYCLE_REASON, refresh=created_jobs is None,
    )
    _process_or_collect(db, job, created_jobs)
    return "jobs_created"


def _process_or_collect(db: Session, job: ESLUpdateJob, created_jobs: list | None) -> None:
    """PERF-2C: bez sběrného listu = dosavadní okamžité zpracování; se sběrným listem se job
    (už commitnutý — záměr je trvale uložen) jen zařadí k hromadnému dispatchi volajícím."""
    if created_jobs is None:
        process_update_job(db, job)
    else:
        created_jobs.append(sa_inspect(job).identity[0])  # bez dalšího SELECTu (job je po commitu expirovaný)


def reconcile_campaign_render_state(db: Session, *, now: datetime | None = None, tenant_id: uuid.UUID | None = None,
                                    device_ids=None) -> dict:
    """
    PROMO-3A4 — periodická (Celery beat, stejná minutová granularita jako
    ostatní lifecycle tasky) convergence smyčka mezi DESIRED render state
    (canonical `resolve_effective_pricing` + `select_template_version` +
    `resolve_applied_background` + `build_render_fingerprint`, viz sdílený
    `resolve_render_decision`) a APPLIED render state
    (`device.applied_fingerprint`, zapisovaný VÝHRADNĚ úspěšným
    `process_job_item` — tahle funkce ho nikdy nezapisuje, jen čte).

    PROMO-3A4B bod 3: trvalá konfigurační chyba (chybějící BASIC/PROMO
    šablona, neplatná pricing data) NEZAKLÁDÁ nový job na každý beat tick —
    `_is_repeated_campaign_config_error` detekuje "stejná chyba jako
    minule" porovnáním hotové chybové zprávy a suppressuje
    (`skipped_config_error_unchanged`). Jakmile se konfigurace opraví,
    `resolve_render_decision` uspěje a reconciliace se okamžitě obnoví.

    Nahrazuje "jen sleduj cenu" (`reconcile_promotion_prices`, PROMO-2) tam,
    kde je zařízení Campaign-relevant (zadání bod 2): stejná cena, jiné
    pozadí/šablona/verze/display_options == pořád drift, který PROMO-2 nikdy
    nezachytil. Pro zařízení mimo Campaign scope (čistě ERP promotion / base,
    nikdy žádnou Campaign membership) se tahle funkce vůbec nespustí (viz
    `_campaign_reconciliation_candidate_device_ids`) — `reconcile_promotion_
    prices` zůstává PLNĚ zodpovědný za ně, žádná duplikace (zadání bod 12).

    CAMPAIGN END/CANCEL (zadání bod 7, 11): funkce sama NEROZLIŠUJE "campaign
    začala" / "campaign skončila" / "campaign zrušena" — je to JEDNA
    canonická convergence smyčka (zadání bod 16 "jedna jednoduchá
    idempotentní convergence smyčka", ne several beat tasky pro start/end/
    edit zvlášť). Cokoliv z toho změní výsledek `resolve_effective_pricing`
    (Campaign skončila -> další overlapping Campaign, nebo ERP Promotion,
    nebo Base — NIKDY se nepředpokládá rovnou Base, resolver rozhoduje sám,
    zadání bod 7-8) a tedy fingerprint, co tahle smyčka při svém dalším běhu
    uvidí a zreconciluje.

    IDEMPOTENCE (zadání bod 15, 24): opakovaný běh beze změny stavu ->
    `jobs_created == 0` u všech kandidátů (fingerprint se shoduje, nebo
    existuje pending job) — ověřeno testy `test_repeated_reconciliation_
    without_change_creates_no_jobs`/`test_pending_job_blocks_duplicate`.

    PERFORMANCE (zadání bod 17): candidate set je UNION dvou cílených
    dotazů (viz `_campaign_reconciliation_candidate_device_ids`), ne plošný
    scan všech tenantů/zařízení; per-kandidát je to 1 device lock + max 1
    `has_pending_update_job` dotaz + `resolve_render_decision` (žádné
    renderování/adaptér, dokud se nerozhodne o vytvoření jobu).
    """
    now = now or datetime.now(timezone.utc)
    result = {
        "candidates_checked": 0, "jobs_created": 0, "jobs_created_config_error": 0,
        "skipped_pending": 0, "skipped_no_change": 0, "skipped_no_product": 0,
        "skipped_config_error_unchanged": 0, "skipped_backoff": 0, "skipped_locked": 0, "errors": 0,
    }
    # 8A-SCALE-1G: produkční task předává kandidáty řízené změnami po částech (app/services/incremental_jobs.py);
    # bez nich (nástroje, testy) celá kandidátní množina jako dřív.
    device_ids = (list(device_ids) if device_ids is not None
                  else _campaign_reconciliation_candidate_device_ids(db, now=now, tenant_id=tenant_id))

    # PERF-2C: (1) levný read-only předfiltr bez zámků — kandidát s platným produktem, bez pending
    # jobu a s fingerprintem == applied je beze změny (dřív pro něj zámek + has_pending + resolve
    # v samostatné transakci). Vše ostatní jde BEZE ZMĚNY přes zamčený `_reconcile_one_device_render_state`
    # (znovu ověří vše pod zámkem). (2) Joby se nezpracovávají po jednom uvnitř smyčky, ale po smyčce
    # hromadně přes `dispatch_update_jobs` (ohraničené chunky, v produkci asynchronně na frontě `updates`).
    template_cache: dict = {}
    pricing_cache: dict = {}
    pending_ids: set = set()
    unchanged = _unchanged_campaign_candidates(
        db, device_ids, now=now, template_cache=template_cache, pricing_cache=pricing_cache, pending_out=pending_ids,
    )
    created_jobs: list[uuid.UUID] = []
    for device_id in device_ids:
        if device_id in unchanged:
            result["candidates_checked"] += 1
            result["skipped_no_change"] += 1
            continue
        if device_id in pending_ids:
            # 8A-SCALE-1G: rozpracovaný update zjištěný hromadně předfiltrem — zamčená cesta by zařízení přeskočila
            # také (`skipped_pending`); když update mezitím doběhl, vezme zařízení další běh / průchod.
            result["candidates_checked"] += 1
            result["skipped_pending"] += 1
            continue
        try:
            outcome = _reconcile_one_device_render_state(
                db, device_id, now=now, created_jobs=created_jobs, template_cache=template_cache,
                pricing_cache=pricing_cache,
            )
        except Exception:  # noqa: BLE001 — jedno zařízení nesmí zastavit reconciliaci ostatních
            logger.exception("campaign_reconciliation_device_failed", extra={"device_id": str(device_id)})
            db.rollback()
            result["errors"] += 1
            continue
        result["candidates_checked"] += 1
        if outcome in result:
            result[outcome] += 1

    if created_jobs:
        result["dispatch"] = dispatch_update_jobs(db, created_jobs)
    return result


PREFILTER_CHUNK = 500


def _unchanged_campaign_candidates(
    db: Session, device_ids: list[uuid.UUID], *, now: datetime, template_cache: dict, pricing_cache: dict,
    pending_out: set | None = None,
) -> set[uuid.UUID]:
    """
    PERF-2C: read-only (bez zámků) určení kandidátů, kteří jsou PROKAZATELNĚ beze změny: existující
    zařízení s produktem téhož tenantu, bez genuinně pending položky (`_pending_item_filter`) a s
    kanonickým `resolve_render_decision` fingerprintem rovným `applied_fingerprint`. Přesně stav,
    kdy by `_reconcile_one_device_render_state` vrátil "skipped_no_change". Cokoliv jiného (chybějící
    produkt, pending job, config chyba, drift) se NEklasifikuje tady — řeší to zamčená cesta beze
    změny. Souběžná změna mezi tímto čtením a koncem běhu se zachytí v dalším (minutovém) běhu —
    stejně jako změna těsně po dosavadním zamčeném vyhodnocení.
    """
    # 8A-SCALE-1G: čtení i výpočet ve VLASTNÍ session (objekty volajícího se neodpojí ani neexpirují).
    from app.db.session import SessionLocal

    read = SessionLocal()
    try:
        unchanged: set[uuid.UUID] = set()
        for start in range(0, len(device_ids), PREFILTER_CHUNK):
            chunk = device_ids[start:start + PREFILTER_CHUNK]
            # 8A-SCALE-1G (ADR 8A-SCALE-1G/12): každé čtení ve vlastní krátké transakci (ne jedna společná přes všechna).
            devices = read.query(ESLDevice).filter(ESLDevice.id.in_(chunk)).all()
            _release_read(read)
            product_ids = {d.assigned_product_id for d in devices if d.assigned_product_id}
            products = {p.id: p for p in read.query(Product).filter(Product.id.in_(product_ids)).all()} if product_ids else {}
            _release_read(read)
            pending = {
                (row.esl_device_id, row.tenant_id)
                for row in read.query(ESLUpdateJobItem.esl_device_id, ESLUpdateJobItem.tenant_id)
                .filter(ESLUpdateJobItem.esl_device_id.in_(chunk), _pending_item_filter(now))
                .distinct()
            }
            _release_read(read)
            # PERF-2C: vstupy kanonického resolveru pro celý chunk dvěma dotazy na tenant (store validace +
            # scoped kandidátní kampaně) místo 2 dotazů na zařízení; precedence dál řeší resolver sám.
            prefetch = None
            pairs_by_tenant: dict = {}
            for device in devices:
                product = products.get(device.assigned_product_id)
                if product is not None and device.store_id is not None:
                    pairs_by_tenant.setdefault(device.tenant_id, set()).add((device.store_id, product.id))
            for tid, pairs in pairs_by_tenant.items():
                prefetch = prefetch_pricing_inputs(read, tid, pairs, now, prefetch)
                _release_read(read)
                prefetch_promotions(read, tid, prefetch)   # 8A-SCALE-1G: promoce hromadně, ne po produktu
                _release_read(read)
            # 8A-SCALE-1G: konec čtecí transakce PŘED výpočtem; co výpočet líně načte (šablony), skončí hned po něm.
            read.expunge_all()
            read.rollback()
            for device in devices:
                product = products.get(device.assigned_product_id)
                if (device.id, device.tenant_id) in pending:
                    if pending_out is not None:
                        pending_out.add(device.id)
                    continue
                if product is None or product.tenant_id != device.tenant_id:
                    continue
                try:
                    *_rest, fingerprint = resolve_render_decision(
                        read, device.tenant_id, device, product, now=now, template_cache=template_cache,
                        pricing_cache=pricing_cache, prefetch=prefetch,
                    )
                except RenderDecisionFailed:
                    continue
                finally:
                    _release_read(read)
                if device.applied_fingerprint == fingerprint:
                    unchanged.add(device.id)
            read.rollback()  # jen čtení — ukončí read transakci (stejně jako rollback v zamčené cestě)
        return unchanged
    finally:
        read.close()


def reconcile_offline_state(db: Session, device: ESLDevice) -> None:
    """
    OFFLINE alert lifecycle po nezávislém readbacku (`confirm_device_state`,
    voláno TĚSNĚ PŘED touto funkcí z `app.worker.poll_device_states`, PŘED
    `reconcile_battery_state` i `reconcile_device_after_recovery` — viz níže,
    proč na pořadí záleží). Stejný princip jako `reconcile_battery_state`,
    jen bez hystereze (OFFLINE/ONLINE je binární stav, žádné pásmo mezi
    dvěma prahy) a BEZ zásahu do `device.status` — ten už correctně nastavil
    `confirm_device_state` z čerstvého readbacku (ONLINE/LOW_BATTERY/UPDATING/
    OFFLINE), tato funkce se stará VÝHRADNĚ o `SystemEvent` (ESL_OFFLINE).

    PŮVODNÍ BUG (stejná třída jako u LOW_BATTERY, viz reconcile_battery_state):
    Dřívější implementace (přímo ve `worker.py`) detekovala "přechod do
    OFFLINE" porovnáním `device.status` s hodnotou z PŘEDCHOZÍHO pollu
    (`previous_status`, čtená na začátku volání, BEZ zámku) — SELECT-pak-INSERT
    bez ochrany proti souběhu. Dva SOUBĚŽNÉ běhy `poll_device_states` nad
    stejným zařízením mohly OBA vidět "ještě ne offline" předchozí stav, OBA
    zavolat `notify_esl_offline` a `emit_event`'s dedupe (`find_active_event`,
    taky jen "zkontroluj, pak vlož") mohl u obou proběhnout dřív, než druhý
    stihl commitnout → DVA nevyřešené ESL_OFFLINE eventy pro stejné zařízení.
    Navíc `is_resolved` se pro ESL_OFFLINE nikde nenastavovalo — event zůstával
    aktivní navždy, takže dedup v `emit_event` by i u SKUTEČNĚ nové, pozdější
    epizody výpadku vždy našel ten starý "aktivní" event a vrátil by JEJ,
    místo aby založil nový (nová epizoda by se vůbec neprojevila).

    ŘEŠENÍ — stejné jako u battery, BEZ DB migrace:
    Zamkne se řádek ZAŘÍZENÍ (`SELECT ... FOR UPDATE`), podmínky se PO ZÍSKÁNÍ
    ZÁMKU ověří znovu nad čerstvě načteným řádkem (`populate_existing`), a
    teprve pak se rozhodne o vytvoření/vyřešení `SystemEvent` — v JEDNÉ
    transakci, kterou `db.commit()` na konci commitne (a zámek uvolní). Druhý
    souběžný běh na stejné zařízení počká na zámek a po jeho získání už uvidí
    event vytvořený/vyřešený tím prvním, takže druhý běh je bezpečný no-op.
    `notify_esl_offline` má v celé aplikaci jediné volací místo (toto), takže
    tento zámek pokrývá kompletně stejnou hrozbu jako u battery.

    PROČ PŘED `reconcile_battery_state`/`reconcile_device_after_recovery`:
    Obě tyto funkce mají vlastní `if device.status == ESLStatus.OFFLINE: return`
    guard a čtou `device.status`/`sync_status` tak, jak je nechal
    `confirm_device_state`. Tato funkce do nich NIKDY nezasahuje (nemění
    `device.status` ani `sync_status`), takže na jejich pořadí VŮČI SOBĚ
    NEZÁLEŽÍ — jde jen o čitelnost (offline lifecycle logicky patří hned za
    samotný readback). Zajišťuje to, že resolve OFFLINE eventu a případná
    cenová reconciliace po návratu online (bod zadání: "nesmí se vzájemně
    blokovat") běží nad stejným, už ustáleným stavem zařízení, nezávisle na
    sobě — první čte/píše jen `SystemEvent`, druhá jen `ESLUpdateJob`/`ESLDevice`
    cenová pole.
    """
    locked_device = (
        db.query(ESLDevice)
        .filter(ESLDevice.id == device.id)
        .populate_existing()
        .with_for_update(key_share=True)
        .first()
    )
    if locked_device is None:
        db.rollback()
        return

    active_event = find_active_event(
        db, tenant_id=locked_device.tenant_id, event_type="ESL_OFFLINE",
        entity_type="ESLDevice", entity_id=str(locked_device.id),
    )
    if apply_offline_state(db, locked_device, active_event):
        db.commit()
        return
    db.rollback()


def apply_offline_state(db: Session, locked_device: ESLDevice, active_event) -> bool:
    """
    PERF-2A: rozhodovací jádro `reconcile_offline_state` BEZ vlastního zámku a commitu — volající
    MUSÍ držet řádkový zámek zařízení (`SELECT ... FOR UPDATE`) a předat aktuální otevřený
    ESL_OFFLINE event (nebo None). Sdílené wrapperem výše i `app.worker.poll_one_device`
    (jedna transakce na zařízení). Vrací True, pokud původní implementace commitovala
    (OFFLINE, nebo vyřešení otevřeného incidentu).
    """
    if locked_device.status == ESLStatus.OFFLINE:
        if active_event is None:
            notify_esl_offline(
                db, tenant_id=locked_device.tenant_id, device_id=str(locked_device.id),
                hardware_id=locked_device.hardware_id, commit=False,
            )
        return True

    if active_event is not None:
        resolve_event(db, active_event, commit=False)
        # PERF-3-FIX-02B: OFFLINE -> ONLINE — zařízení může být hned synchronizováno (backoff z doby
        # výpadku už nic neříká o současné doručitelnosti).
        reset_delivery_backoff(locked_device)
        notify_offline_recovered(
            db, tenant_id=locked_device.tenant_id, device_id=str(locked_device.id),
            hardware_id=locked_device.hardware_id, commit=False,
        )
        return True
    if locked_device.delivery_backoff_reason == DELIVERY_OFFLINE_REASON:
        # PERF-3-FIX-02B: backoff vznikl kvůli nedosažitelnosti (DEVICE_OFFLINE), ale čerstvý readback ukazuje
        # zařízení dosažitelné — návrat online i mezi dvěma polly (bez otevřeného ESL_OFFLINE incidentu).
        # Trvalé odmítnutí (UPDATE_REJECTED) dosažitelného zařízení se tímto NEruší.
        return reset_delivery_backoff(locked_device)
    return False


def reconcile_battery_state(db: Session, device: ESLDevice) -> None:
    """
    Battery alert lifecycle po nezávislém readbacku (`confirm_device_state`,
    voláno TĚSNĚ PŘED touto funkcí z `app.worker.poll_device_states`, stejně
    jako `reconcile_device_after_recovery` výše). Řeší dva historicky
    pozorované problémy s LOW_BATTERY eventy:

    1) DUPLICITNÍ eventy pro STEJNÝ nevyřešený incident. Dřívější implementace
       (přímo ve `worker.py`, před touto změnou) detekovala "přechod do
       LOW_BATTERY" porovnáním `battery_percentage` s hodnotou z PŘEDCHOZÍHO
       pollu (Python proměnná čtená na začátku KAŽDÉHO volání
       `poll_device_states`) — čisté "SELECT, pak (o pár řádků dál) INSERT" bez
       jakéhokoliv zámku. Dva SOUBĚŽNÉ běhy `poll_device_states` (stejná třída
       hrozby jako u `reconcile_device_after_recovery`) mohly OBA přečíst
       stejnou "ještě ne-low" předchozí hodnotu, OBA vyhodnotit "právě teď
       nastal přechod", a OBA zavolat `notify_low_battery` — `emit_event`
       dedupe kontrola (`find_active_event`) je taky jen "zkontroluj
       neexistenci, pak vlož", takže obě souběžné transakce mohly projít
       kontrolou dřív, než ta druhá stihla commitnout svůj nový SystemEvent →
       DVA nevyřešené LOW_BATTERY eventy pro stejné zařízení a stejný incident
       (přesně bug pozorovaný dřív: opakované LOW_BATTERY eventy pro stejné
       zařízení s 9 % baterie v krátkém odstupu). Řešení je STEJNÉ jako u
       recovery jobů: zamknout řádek ZAŘÍZENÍ (`SELECT ... FOR UPDATE`) PŘED
       kontrolou "existuje už nevyřešený event", takže druhý souběžný běh na
       zámek počká a po jeho získání už uvidí event vytvořený tím prvním.

    2) CHYBĚJÍCÍ AUTOMATICKÉ VYŘEŠENÍ při zotavení baterie. Dřívější
       implementace nikdy nenastavovala `is_resolved = True` — LOW_BATTERY
       event zůstával navždy "aktivní", i kdyby baterii uživatel dávno
       vyměnil. To má i druhotný důsledek: kdyby baterie POZDĚJI klesla ZNOVA
       (nový, jinak nesouvisející incident), dedupe kontrola v `emit_event` by
       našla TENTO starý (stále nevyřešený) event a vrátila by JEJ místo
       založení nového — takže skutečně nový incident by se vůbec neprojevil
       jako nová událost. Řešení: `is_resolved` řídí VÝHRADNĚ tato funkce, na
       základě hystereze (viz níže), ne dedupe v `emit_event`.

    HYSTEREZE (`settings.LOW_BATTERY_WARNING_THRESHOLD` /
    `settings.LOW_BATTERY_RECOVERY_THRESHOLD`, RECOVERY > WARNING): brání
    "flapping" alertů těsně kolem jedné hranice (19 % -> LOW -> 20 % -> OK ->
    19 % -> LOW -> ...). Dokud existuje AKTIVNÍ (nevyřešený) LOW_BATTERY event,
    zařízení zůstává v `ESLStatus.LOW_BATTERY`, i když baterie je už nad
    WARNING, dokud nedosáhne vyššího RECOVERY prahu.

    OFFLINE MÁ PŘEDNOST: pokud je zařízení OFFLINE, readback baterie nelze
    věřit — funkce se rovnou vrátí (viz časná návratnost níže) a existující
    aktivní LOW_BATTERY event zůstává BEZE ZMĚNY (ani nový, ani resolve) až do
    dalšího pollu PO návratu ONLINE, kdy se battery stav vyhodnotí znovu.

    LOW_BATTERY NEBLOKUJE update ceny: tato funkce mění pouze `device.status`
    a `SystemEvent` — nikdy `desired_price`/`sync_status`/`actual_price`, a nic
    v `process_job_item`/adaptérové vrstvě nekontroluje `device.status ==
    LOW_BATTERY` před odesláním update příkazu (jediná podmínka pro odmítnutí
    je `not adapter_device.online`, viz simulator.py::update_display).
    """
    if device.status == ESLStatus.OFFLINE:
        return
    if device.battery_percentage is None:
        return

    locked_device = (
        db.query(ESLDevice)
        .filter(ESLDevice.id == device.id)
        .populate_existing()
        .with_for_update(key_share=True)
        .first()
    )
    if locked_device is None:
        db.rollback()
        return
    if locked_device.status == ESLStatus.OFFLINE or locked_device.battery_percentage is None:
        db.rollback()
        return

    active_event = find_active_event(
        db, tenant_id=locked_device.tenant_id, event_type="LOW_BATTERY",
        entity_type="ESLDevice", entity_id=str(locked_device.id),
    )
    if apply_battery_state(db, locked_device, active_event):
        db.commit()
        return
    db.rollback()


def apply_battery_state(db: Session, locked_device: ESLDevice, active_event) -> bool:
    """
    PERF-2A: rozhodovací jádro `reconcile_battery_state` (hystereze WARNING/RECOVERY, LOW_BATTERY
    lifecycle) BEZ vlastního zámku a commitu — volající drží řádkový zámek zařízení a předá aktuální
    otevřený LOW_BATTERY event (nebo None). OFFLINE / neznámá baterie = beze změny (False).
    Vrací True, pokud původní implementace commitovala.
    """
    if locked_device.status == ESLStatus.OFFLINE or locked_device.battery_percentage is None:
        return False

    if locked_device.battery_percentage < settings.LOW_BATTERY_WARNING_THRESHOLD:
        locked_device.status = ESLStatus.LOW_BATTERY
        if active_event is None:
            notify_low_battery(
                db, tenant_id=locked_device.tenant_id, device_id=str(locked_device.id),
                hardware_id=locked_device.hardware_id, percentage=locked_device.battery_percentage, commit=False,
            )
        return True

    if active_event is not None:
        if locked_device.battery_percentage >= settings.LOW_BATTERY_RECOVERY_THRESHOLD:
            resolve_event(db, active_event, commit=False)
            notify_battery_recovered(
                db, tenant_id=locked_device.tenant_id, device_id=str(locked_device.id),
                hardware_id=locked_device.hardware_id, percentage=locked_device.battery_percentage, commit=False,
            )
            # confirm_device_state (volané PŘED touto funkcí) už device.status
            # nastavilo na ONLINE/UPDATING podle adaptéru — battery_percentage
            # je tu >= RECOVERY, tedy i >= WARNING, takže adaptér už sám
            # NEhlásí LOW_BATTERY. Není co přepisovat.
        else:
            # Hysterezní pásmo (WARNING <= battery < RECOVERY) a incident je
            # POŘÁD aktivní — zůstáváme v LOW_BATTERY, i když adaptér by sám
            # (bez hystereze) už klasifikoval zařízení jako ONLINE.
            locked_device.status = ESLStatus.LOW_BATTERY
        return True
    return False


# =====================================================================================
# 8A-2B-6: aktualizace obsahu displeje = obchodní příprava + trvalá SET_DISPLAY operace.
# Mapování stavů, počítání pokusů a vztah ke starému retry položky: viz hlavička modulu.
# =====================================================================================

_JOBS_TO_SETTLE = "esl_jobs_to_settle"
_OPERATION_OWNED_WAKEUPS = "esl_operation_owned_wakeups"
# 8A-2B-6P: položka, kterou právě zpracovává `process_job_item`, a stav, který jí finalizace operace
# zapsala — smyčka přes položky ho pak nečte z DB znovu (commit by jinak vynutil SELECT na položku).
_TRACKED_ITEM = "esl_tracked_item"
_TRACKED_ITEM_STATE = "esl_tracked_item_state"


@dataclass(frozen=True)
class JobRef:
    """Neměnný snímek toho, co zpracování položky z jobu potřebuje. Smyčky přes položky (`process_update_job`,
    `process_update_items`) ho sestaví jednou — ORM objekt jobu by se po každém commitu načítal znovu."""
    id: uuid.UUID
    tenant_id: uuid.UUID
    reason: str | None

# Stav operace -> stav čekající položky. QUEUED / DISPATCHING / SUBMITTED tu nejsou: položka zůstává
# PROCESSING, dokud executor nezapíše výsledek.
_ITEM_STATUS_BY_OPERATION = {
    OperationStatus.ACCEPTED: JobStatus.SUCCESS,
    OperationStatus.CONFIRMED: JobStatus.SUCCESS,
    OperationStatus.RETRY_WAIT: JobStatus.RETRYING,
    OperationStatus.VERIFY_REQUIRED: JobStatus.RETRYING,
    OperationStatus.WAITING_CONNECTIVITY: JobStatus.RETRYING,
    OperationStatus.FAILED: JobStatus.FAILED,
    OperationStatus.CANCELLED: JobStatus.CANCELLED,
    OperationStatus.EXPIRED: JobStatus.CANCELLED,
    OperationStatus.SUPERSEDED: JobStatus.CANCELLED,
}


def _waiting_items(db: Session, operation_id: uuid.UUID) -> list[ESLUpdateJobItem]:
    """Položky jobů, které na operaci čekají — zamčené (pořadí zámků: zařízení -> operace -> položka;
    volající drží zámek zařízení). Poslední v pořadí je nejnovější požadavek."""
    if any(isinstance(pending, ESLUpdateJobItem) for pending in db.dirty):
        # 8A-2B-6P: výsledek odeslání a jeho ověření se smí zapisovat v JEDNÉ transakci. Session
        # neflushuje sama a `populate_existing` by rozpracované změny položek přepsal hodnotami z DB.
        db.flush()
    return (
        db.query(ESLUpdateJobItem)
        .filter(ESLUpdateJobItem.hardware_operation_id == operation_id,
                ESLUpdateJobItem.status.in_(PROCESSABLE_ITEM_STATUSES))
        .order_by(ESLUpdateJobItem.created_at, ESLUpdateJobItem.id)
        .populate_existing()
        .with_for_update()
        .all()
    )


_ACCEPT_ITEMS = None


def _accept_waiting_items(db: Session, operation_id: uuid.UUID, *, now: datetime) -> list:
    """
    Přijatý příkaz: čekající položky operace -> SUCCESS se započteným fyzickým pokusem, JEDNÍM příkazem
    (`UPDATE ... RETURNING` místo SELECT FOR UPDATE + UPDATE). Zápis je stejný, jaký pro přijatý příkaz
    dělá `project_operation_to_items`; řádkové zámky i pořadí zámků (zařízení -> operace -> položka)
    se nemění. Vrací řádky (id, job_id, attempts) seřazené jako `_waiting_items` — poslední je nejnovější.
    """
    global _ACCEPT_ITEMS
    if _ACCEPT_ITEMS is None:  # sestaví se jednou; hodnoty jdou jako parametry
        items = ESLUpdateJobItem.__table__
        _ACCEPT_ITEMS = (
            update(items)
            .where(items.c.hardware_operation_id == bindparam("accept_operation_id"),
                   items.c.status.in_(PROCESSABLE_ITEM_STATUSES))
            .values(status=JobStatus.SUCCESS, attempts=items.c.attempts + 1, completed_at=bindparam("accept_now"),
                    last_error=None, next_retry_at=None)
            .returning(items.c.id, items.c.job_id, items.c.attempts, items.c.created_at)
        )
    rows = db.execute(_ACCEPT_ITEMS, {"accept_operation_id": operation_id, "accept_now": now}).all()
    rows.sort(key=lambda row: (row.created_at, row.id))
    if rows:
        db.info.setdefault(_JOBS_TO_SETTLE, set()).update(row.job_id for row in rows)
        tracked = db.info.get(_TRACKED_ITEM)
        for row in rows:
            if row.id == tracked:
                db.info[_TRACKED_ITEM_STATE] = (JobStatus.SUCCESS, row.attempts)
    return rows


def project_operation_to_items(
    db: Session, items: list[ESLUpdateJobItem], status: OperationStatus, *, now: datetime,
    last_error: str | None = None, next_attempt_at: datetime | None = None,
) -> None:
    """Promítne stav operace do čekajících položek (jediné místo mapování) a poznamená si joby,
    kterým je po commitu potřeba přepočítat stav (`settle_job_statuses`)."""
    item_status = _ITEM_STATUS_BY_OPERATION.get(status)
    if item_status is None or not items:
        return
    for item in items:
        item.status = item_status
        if item_status == JobStatus.SUCCESS:
            item.completed_at, item.last_error, item.next_retry_at = now, None, None
        elif item_status == JobStatus.RETRYING:
            item.last_error = (last_error or item.last_error or "")[:500] or None
            # 8A-2B-8: zaparkovaná operace (bez termínu) drží položku ve viditelném stavu "čeká na konektivitu".
            item.next_retry_at = next_attempt_at or (
                now + CONNECTIVITY_ITEM_HOLD if status is OperationStatus.WAITING_CONNECTIVITY else now)
        else:
            item.last_error = (last_error or item.last_error or "")[:500] or None
            item.next_retry_at = None
    if status is OperationStatus.WAITING_CONNECTIVITY:
        # 8A-2B-7: čekání na konektivitu retry položky neuspíší (rozhoduje circuit a dispatcher) — při
        # výpadku gateway by jinak vznikl jeden naplánovaný task na každou čekající položku.
        db.info.setdefault(_OPERATION_OWNED_WAKEUPS, set()).update(item.id for item in items)
    db.info.setdefault(_JOBS_TO_SETTLE, set()).update(item.job_id for item in items)
    tracked = db.info.get(_TRACKED_ITEM)
    if tracked is not None:
        for item in items:
            if item.id == tracked:
                db.info[_TRACKED_ITEM_STATE] = (item.status, item.attempts)


def _begin_item_tracking(db: Session, item_id: uuid.UUID) -> None:
    db.info[_TRACKED_ITEM] = item_id
    db.info.pop(_TRACKED_ITEM_STATE, None)


def _end_item_tracking(db: Session, *, discard: bool = False) -> None:
    """Konec sledování položky. `discard` = finalizace neskončila commitem: zapsaný stav neplatí."""
    db.info.pop(_TRACKED_ITEM, None)
    if discard:
        db.info.pop(_TRACKED_ITEM_STATE, None)


def settled_item_state(db: Session, item: ESLUpdateJobItem) -> tuple[JobStatus, int]:
    """(stav, attempts) položky po `process_job_item`: to, co jí zapsala a commitla finalizace operace,
    jinak (pokus skončil už v přípravě, cizí implementace v testu) aktuální hodnoty z DB."""
    state = db.info.pop(_TRACKED_ITEM_STATE, None)
    return state if state is not None else (item.status, item.attempts)


def settle_job_statuses(db: Session, *, skip: uuid.UUID | None = None) -> None:
    """Přepočítá stav jobů, jejichž položky změnil výsledek operace. Volá se AŽ PO commitu výsledku —
    zámek jobu se nikdy nebere při držení zámku zařízení. `skip` = job, který si přepočítá volající."""
    job_ids = db.info.pop(_JOBS_TO_SETTLE, None)
    for job_id in sorted(job_ids or (), key=str):
        if job_id == skip:
            continue
        # 8A-SCALE-1F (ADR 8A-SCALE-1F/8): job, který se zpracovává a má dál čekající položky, by přepočet nezměnil —
        # nezamyká se. Jeden levný dotaz místo zámku řádku jobu po KAŽDÉ dokončené operaci (u jobu s 500 položkami se
        # na tom řádku řadily všechny finalizace: 2 595 čekání nad 100 ms a max 1,0 s ve vývojovém běhu 1F). Bezpečné:
        # přepočet běží až PO commitu výsledku položky, takže ta, která commitne jako poslední, už žádnou čekající
        # nevidí a přepočet provede (souběžné poslední commity ho provedou obě, pod zámkem).
        row = db.execute(_JOB_STILL_PROCESSING, {"job": job_id}).first()
        db.rollback()
        if row is None or (row.status == JobStatus.PROCESSING.value and row.pending):
            continue
        job = db.get(ESLUpdateJob, job_id)
        if job is not None:
            recompute_job_status(db, job)


_JOB_STILL_PROCESSING = sa_text(
    "SELECT j.status::text AS status, EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.job_id = j.id "
    "AND i.status IN ('QUEUED', 'PROCESSING')) AS pending FROM esl_update_jobs j WHERE j.id = :job")


def cancel_display_update_for(db: Session, device: ESLDevice, *, code: str, message: str, now: datetime) -> None:
    """Zruší otevřenou SET_DISPLAY operaci zařízení (pokud ji právě nedrží executor) a její čekající
    položky jobů uzavře jako CANCELLED. Volá se pod zámkem zařízení; necommituje."""
    cancelled = hw_ops.cancel_open_set_display(db, device, code=code, message=message, now=now)
    if cancelled is not None:
        project_operation_to_items(
            db, _waiting_items(db, cancelled.id), OperationStatus.CANCELLED, now=now, last_error=message,
        )


def _apply_business_fingerprint(device: ESLDevice, operation: HardwareOperation) -> None:
    """applied_fingerprint / applied_promo = obchodní rozhodnutí o renderu u poslední PŘIJATÉ
    aktualizace (čte je jen kampaňová reconciliace). Operace si ho nese od přípravy v `parameters`."""
    parameters = operation.parameters or {}
    if parameters.get("render_fingerprint"):
        device.applied_fingerprint = parameters["render_fingerprint"]
        device.applied_promo = bool(parameters.get("promo_active"))


def _confirm_operation_from_observation(db: Session, device: ESLDevice) -> None:
    """Pasivní pozorování (poll) právě doložilo desired obsah: uzavři operaci, která na potvrzení
    čekala, a dorovnej její položky. Volá se pod zámkem zařízení, necommituje."""
    now = datetime.now(timezone.utc)
    operation = hw_ops.confirm_set_display_from_observation(db, device, now=now)
    if operation is None:
        return
    project_operation_to_items(db, _waiting_items(db, operation.id), OperationStatus.CONFIRMED, now=now)
    _apply_business_fingerprint(device, operation)
    reset_delivery_backoff(device)


class _SetDisplayHandler(OperationHandler):
    """
    Co výsledek SET_DISPLAY operace znamená pro zařízení a čekající položky jobů. Stav obsahu displeje
    mění VÝHRADNĚ přes app/hardware/display_state.py (apply_submit_outcome / apply_device_observation) —
    porovnávání otisků tu není. Kompatibilní zápisy (audit ESL_UPDATE_*, incident UPDATE_FAILED,
    delivery backoff) vznikají ve stejných okamžicích jako před 2B-6; audit jen tehdy, když na výsledek
    čeká položka jobu (samotné automatické opakování operace audit nezapisuje).
    """

    @staticmethod
    def _primary(operation: HardwareOperation, items: list[ESLUpdateJobItem]):
        """Nejnovější čekající položka + důvod jejího jobu (zdroj pro audit). Důvod si operace nese od
        přípravy v `parameters` — žádný dotaz na job při každé finalizaci."""
        if not items:
            return None, None
        return items[-1], (operation.parameters or {}).get("source")

    def _audit_accepted(self, ctx: StepContext, note: dict, *, confirmed: bool) -> None:
        device = ctx.device
        if not note.get("job_item_id"):
            return
        ids = {"job_id": note["job_id"], "job_item_id": note["job_item_id"], "attempt": note["attempt"],
               "hardware_operation_id": str(ctx.operation.id)}
        if confirmed:
            new_value, stage = {"confirmed_price": device.actual_price}, "confirmed_by_readback"
        else:
            new_value = {"desired_price": note.get("target_price"), "confirmed_price": device.actual_price}
            stage = "command_accepted_not_yet_confirmed"
        write_audit_log(
            ctx.db, tenant_id=device.tenant_id, action=AuditAction.ESL_UPDATE_SUCCEEDED, user_id=ctx.actor_user_id,
            entity_type="ESLDevice", entity_id=str(device.id), store_id=device.store_id, source=note["source"],
            commit=False, system_actor=(ctx.actor_user_id is None), new_value=new_value, details={"stage": stage, **ids},
        )

    def _accepted(self, ctx: StepContext, items: list, *, projected: bool = False) -> dict:
        """Příkaz byl přijat (nebo je doloženo, že dorazil): položky SUCCESS, applied stav zařízení.
        `projected` = položky už jako SUCCESS zapsal `_accept_waiting_items` (pak jsou to jen jeho řádky)."""
        device, operation = ctx.device, ctx.operation
        primary, reason = self._primary(ctx.operation, items)
        note = {"source": reason or "HARDWARE_OPERATION", "target_price": (operation.parameters or {}).get("target_price")}
        if primary is not None:
            note.update(job_id=str(primary.job_id), job_item_id=str(primary.id), attempt=primary.attempts)
        if not projected:
            project_operation_to_items(ctx.db, items, OperationStatus.ACCEPTED, now=ctx.now)
        device.last_error = None
        _apply_business_fingerprint(device, operation)
        drop_stale_legacy_in_sync(device)
        return note

    def _failed(self, ctx: StepContext, items: list[ESLUpdateJobItem], transition: Transition, message: str, *,
                delivery_reason: str | None) -> None:
        """Odeslání se nepovedlo (nebo je doloženo, že obsah nedorazil): RETRY_WAIT -> položky RETRYING,
        FAILED -> položky FAILED + delivery backoff zařízení."""
        db, device, operation, now = ctx.db, ctx.device, ctx.operation, ctx.now
        message = (message or "unknown")[:500]
        next_attempt_at = (
            now + timedelta(seconds=transition.delay_seconds) if transition.delay_seconds is not None else None
        )
        project_operation_to_items(db, items, transition.status, now=now, last_error=message, next_attempt_at=next_attempt_at)
        device.sync_status = SyncStatus.OUT_OF_SYNC
        device.last_error = message
        primary, reason = self._primary(operation, items)
        if primary is not None:
            write_audit_log(
                db, tenant_id=device.tenant_id, action=AuditAction.ESL_UPDATE_FAILED, user_id=ctx.actor_user_id,
                entity_type="ESLDevice", entity_id=str(device.id), store_id=device.store_id, source=reason,
                success=False, commit=False, system_actor=(ctx.actor_user_id is None),
                details={
                    "error": message, "stage": "command_rejected", "job_id": str(primary.job_id),
                    "job_item_id": str(primary.id), "attempt": primary.attempts, "item_status": primary.status.value,
                    "hardware_operation_id": str(operation.id),
                    "failure_class": transition.failure_class.value if transition.failure_class else None,
                    "failure_code": transition.failure_code,
                },
            )
        if transition.status is not OperationStatus.WAITING_CONNECTIVITY:
            # 8A-2B-8: nedostupná TRASA není porucha zařízení — žádný device incident ani notifikace; výpadek
            # hlásí JEDEN incident gateway / prodejny (app/services/gateway_health_service.py).
            notify_update_failed(
                db, tenant_id=device.tenant_id, device_id=str(device.id), hardware_id=device.hardware_id, error=message,
                commit=False,
            )
        if transition.status is not OperationStatus.FAILED:
            return
        if primary is not None:
            _signal_retry_exhausted_if_final(
                db, db.get(ESLUpdateJob, primary.job_id), primary, device, stage="command_rejected",
                delivery_reason=delivery_reason, final=True,
            )
        else:
            register_delivery_exhausted(db, device, now=now, reason=delivery_reason or "COMMAND_REJECTED")

    def on_submit(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        device, operation = ctx.device, ctx.operation
        if device is None:
            return transition
        apply_submit_outcome(
            device, outcome, submitted_fingerprint=operation.desired_fingerprint,
            required=required_confirmation_level_of(device), now=ctx.now,
        )
        if outcome.accepted:
            # Nejčastější výsledek: čekající položky se zamknou, započte se jim pokus a uzavřou se jedním
            # příkazem (8A-2B-6P) — stejný zápis jako cesta níže + `project_operation_to_items`.
            note = self._accepted(ctx, _accept_waiting_items(ctx.db, operation.id, now=ctx.now), projected=True)
            if ctx.verify_follows:
                ctx.run.notes["accepted"] = note  # audit zapíše až ověření (ví, zda readback obsah potvrdil)
            else:
                self._audit_accepted(ctx, note, confirmed=False)
            return transition
        items = _waiting_items(ctx.db, operation.id)
        for item in items:
            item.attempts += 1  # položka byla svědkem fyzického pokusu (viz hlavička modulu)
        message = outcome.message or outcome.error_code or "unknown"
        if transition.status is OperationStatus.VERIFY_REQUIRED:
            # Výsledek NEZNÁME: žádný incident ani audit selhání, dokud dotaz neřekne pravdu.
            project_operation_to_items(ctx.db, items, transition.status, now=ctx.now, last_error=message, next_attempt_at=ctx.now)
            device.sync_status = SyncStatus[legacy_sync_status(device.display_sync_state)]
            return transition
        self._failed(
            ctx, items, transition, message,
            # Nedosažitelnost (zařízení, gateway i prodejna) je JEDEN důvod backoffu — ruší ho readback,
            # jakmile je zařízení znovu dosažitelné. Rozhoduje normalizovaná třída výsledku.
            delivery_reason=DELIVERY_OFFLINE_REASON if outcome.outcome_class is OutcomeClass.UNREACHABLE else outcome.error_code,
        )
        return transition

    def on_query(self, ctx: StepContext, result: QueryResult) -> Transition:
        db, device, operation, now = ctx.db, ctx.device, ctx.operation, ctx.now
        if device is None:
            return Transition(OperationStatus.FAILED, FailureClass.INTERNAL_ERROR, "DEVICE_MISSING")
        status_before = OperationStatus(ctx.status_before)
        # RECOVERY-2: neshoda hned po přijatém příkazu = běžný EPD refresh; PRICE_MISMATCH vznikne až
        # z následného nezávislého readbacku (emit_mismatch=False).
        active_events = find_active_events(
            db, tenant_id=device.tenant_id, entity_type="ESLDevice", entity_id=str(device.id),
            event_types=("PRICE_MISMATCH", "UPDATE_FAILED"),
        )
        apply_device_observation(
            db, device, result, user_id=ctx.actor_user_id, emit_mismatch=False, active_events=active_events,
            own_operation=True,
        )
        accepted_note = ctx.run.notes.pop("accepted", None)
        resend_requested = ctx.run.notes.pop("resend_if_unconfirmed", False)
        # Odeslání v témže běhu už čekající položky uzavřelo (SUCCESS) — znovu se nenačítají.
        items = [] if accepted_note is not None else _waiting_items(db, operation.id)
        evidence = result.content
        fingerprint = evidence.content_fingerprint if evidence is not None else None

        if (device.display_sync_state == DisplaySyncState.IN_SYNC.value
                and device.desired_version == operation.desired_version
                and device.desired_fingerprint == operation.desired_fingerprint):
            # Readback doložil přesně cíl operace na úrovni, kterou connection vyžaduje.
            operation.reached_confirmation_level = device.confirmation_level
            note = accepted_note if accepted_note is not None else self._accepted(ctx, items)
            # PERF-3-FIX-02B: teprve POTVRZENÉ doručení ruší delivery backoff.
            reset_delivery_backoff(device)
            self._audit_accepted(ctx, note, confirmed=True)
            leftover = active_events.get("UPDATE_FAILED")
            if leftover is not None:
                resolve_event(db, leftover, commit=False)
            return Transition(OperationStatus.CONFIRMED)

        if accepted_note is not None:
            # Příkaz přijat, displej ho (zatím) nepotvrdil — legitimní mezistav, položka je SUCCESS.
            self._audit_accepted(ctx, accepted_note, confirmed=False)

        if fingerprint is not None and fingerprint != operation.desired_fingerprint and not evidence.pending:
            # Dosažitelné zařízení PROKAZATELNĚ zobrazuje jiný obsah: SET_DISPLAY je idempotentní
            # stavem, takže bezpečné opakování je na místě (v mezích rozpočtu operace).
            if status_before is OperationStatus.VERIFY_REQUIRED:
                transition = retry_or_fail(FailureClass.UNKNOWN_OUTCOME, "NOT_APPLIED",
                                           attempt_count=operation.attempt_count, max_attempts=operation.max_attempts)
                message = "Ověření po nejistém výsledku: zařízení obsah nepřijalo"
            else:
                transition, message = self._readback_mismatch(ctx, fingerprint)
                if (transition.status is OperationStatus.RETRY_WAIT and resend_requested and ctx.run.submits == 0):
                    # Běh vyvolal NOVÝ obchodní požadavek a opakované odeslání je na řadě: odešle se hned v tomto
                    # běhu (stejně jako u přijatého, ale nepotvrzeného obsahu níže), ne až po backoffu.
                    ctx.run.notes["continue"] = True
                    transition = Transition(OperationStatus.RETRY_WAIT, transition.failure_class, transition.failure_code, 0.0)
            if transition.status is OperationStatus.ACCEPTED:
                return transition   # 8A-SCALE-1F: první nesouhlas — nic neselhalo, čte se znovu
            if items or transition.status is OperationStatus.FAILED:
                self._failed(ctx, items, transition, message, delivery_reason=transition.failure_code)
            return transition

        if evidence is not None and evidence.pending and status_before is OperationStatus.VERIFY_REQUIRED:
            # Zařízení drží přijatý, dosud nevykreslený obsah: nejistý příkaz tedy DORAZIL.
            self._audit_accepted(ctx, self._accepted(ctx, items), confirmed=False)
            return verify_undetermined(OperationStatus.ACCEPTED, verify_count=operation.verify_count)

        if (status_before is OperationStatus.ACCEPTED and resend_requested and ctx.run.submits == 0
                and result.outcome_class is OutcomeClass.CONFIRMED and result.reachable is not False
                and operation.attempt_count < operation.max_attempts):
            # Nový obchodní požadavek na obsah, který zařízení DŘÍVE přijalo, ale stále nepotvrdilo (tento
            # běh sám nic neodeslal): odešle se znovu — stejné chování jako nový update job před 2B-6 —
            # v rozpočtu téže operace.
            ctx.run.notes["continue"] = True
            return Transition(OperationStatus.RETRY_WAIT, None, "RESEND_REQUESTED", 0.0)

        transition = verify_undetermined(status_before, verify_count=operation.verify_count)
        if transition.status is OperationStatus.FAILED:
            self._failed(ctx, items, transition, "Výsledek odeslání se nepodařilo ověřit", delivery_reason=transition.failure_code)
        else:
            project_operation_to_items(
                db, items, transition.status, now=now, last_error=operation.failure_message,
                next_attempt_at=now + timedelta(seconds=transition.delay_seconds) if transition.delay_seconds else None,
            )
        return transition

    @staticmethod
    def _readback_mismatch(ctx: StepContext, read_fingerprint: str) -> tuple[Transition, str]:
        """
        8A-SCALE-1F (ADR 8A-SCALE-1F/5): zařízení příkaz přijalo, ale zpětné čtení doložilo JINÝ obsah.

            1. nesouhlas od posledního odeslání  -> počkat (HW_READBACK_RECHECK_SECONDS / limits připojení) a ČÍST znovu;
                                                    čtení mohlo předběhnout překreslení nebo zachytit rozepsaný stav
            2. nesouhlas (i po druhém čtení)     -> JEDNO opakované odeslání na operaci (v mezích max_attempts)
            další nesouhlas po opakovaném odeslání a jeho druhém čtení -> FAILED / READBACK_MISMATCH

        Každý nesouhlas zanechá stopu: řádek pokusu QUERY (error_code READBACK_MISMATCH + očekávaný a přečtený otisk
        a rozhodnutí) a strukturovaný log `hardware_readback_mismatch`. Čítače nese operace v `parameters["readback"]`
        (nový cíl operace je nuluje — parametry se s novým cílem zakládají znovu).
        """
        device, operation = ctx.device, ctx.operation
        state = dict((operation.parameters or {}).get("readback") or {})
        mismatches, resends = int(state.get("mismatches", 0)) + 1, int(state.get("resends", 0))
        if mismatches == 1:
            connection, _gateway = route_snapshot(device)
            wait = (getattr(connection, "limits", None) or {}).get("readback_recheck_seconds")
            if isinstance(wait, bool) or not isinstance(wait, (int, float)) or wait < 0:
                wait = settings.HW_READBACK_RECHECK_SECONDS
            decision, transition = "RECHECK", Transition(OperationStatus.ACCEPTED, delay_seconds=float(wait))
            message = "Zpětné čtení nesouhlasí s odeslaným obsahem — čte se znovu"
        elif resends < 1 and operation.attempt_count < operation.max_attempts:
            decision, mismatches, resends = "RESEND", 0, resends + 1
            transition = Transition(OperationStatus.RETRY_WAIT, FailureClass.CONTENT_MISMATCH, "READBACK_MISMATCH",
                                    float(retry_backoff_seconds(operation.attempt_count)))
            message = "Zařízení příkaz přijalo, ale i po druhém čtení zobrazuje jiný obsah — odešle se znovu"
        else:
            decision = "FAILED"
            transition = Transition(OperationStatus.FAILED, FailureClass.CONTENT_MISMATCH, "READBACK_MISMATCH")
            message = "Zařízení příkaz přijalo, ale zobrazuje jiný obsah (i po opakovaném odeslání)"
        operation.parameters = {**(operation.parameters or {}), "readback": {"mismatches": mismatches, "resends": resends}}
        expected = operation.desired_fingerprint or ""
        ctx.run.notes[hw_ops.QUERY_EVIDENCE] = {
            "error_code": "READBACK_MISMATCH", "failure_class": FailureClass.CONTENT_MISMATCH.value,
            "message": f"Nesouhlas zpětného čtení: očekáván otisk {expected[:16]}, přečten {read_fingerprint[:16]}; rozhodnutí {decision}",
        }
        logger.warning("hardware_readback_mismatch", extra={
            "tenant_id": str(operation.tenant_id), "device_id": str(operation.device_id), "operation_id": str(operation.id),
            "generation": operation.generation, "expected_fingerprint": expected, "read_fingerprint": read_fingerprint,
            "decision": decision, "resends": resends, "attempt_count": operation.attempt_count,
        })
        return transition, message

    def on_callback(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        """8A-2B-11: výsledek odeslání z callbacku providera bez readbacku. Stav displeje mění STEJNÁ funkce jako
        u synchronního výsledku odeslání (display_state.apply_submit_outcome): potvrzení vznikne jen tehdy, když
        úroveň důkazu — už oříznutá na úroveň deklarovanou providerem — splňuje požadavek connection."""
        device, operation = ctx.device, ctx.operation
        if device is None:
            return transition
        apply_submit_outcome(
            device, outcome, submitted_fingerprint=operation.desired_fingerprint,
            required=required_confirmation_level_of(device), now=ctx.now,
        )
        device.sync_status = SyncStatus[legacy_sync_status(device.display_sync_state)]
        if outcome.accepted:
            if device.display_sync_state == DisplaySyncState.IN_SYNC.value:
                device.actual_price = device.desired_price
                device.last_error = None
                _apply_business_fingerprint(device, operation)
                reset_delivery_backoff(device)
            return transition
        self._failed(
            ctx, _waiting_items(ctx.db, operation.id), transition, outcome.message or outcome.error_code or "unknown",
            delivery_reason=outcome.error_code,
        )
        return transition

    def on_closed(self, ctx: StepContext, transition: Transition) -> None:
        if ctx.device is None:
            return
        project_operation_to_items(
            ctx.db, _waiting_items(ctx.db, ctx.operation.id), transition.status, now=ctx.now,
            # 8A-2B-11: důvod uzavření dodaný tím, kdo operaci zavírá (režim prodejny), jinak obecný text.
            last_error=(ctx.run.notes.get(hw_ops.CLOSED_REASON)
                        or "Fyzická operace byla uzavřena bez odeslání (obsah už není aktuální)"),
        )


hw_ops.register_handler(HardwareOperationKind.SET_DISPLAY, _SetDisplayHandler())


class _VerifyHandler(OperationHandler):
    """Ruční refresh-status = cílené ověření: JEDEN dotaz, výsledek se zapíše jako pozorování. Nikdy
    nezakládá SET_DISPLAY. CONFIRMED = dotaz proběhl (i když zařízení hlásí offline)."""

    def on_query(self, ctx: StepContext, result: QueryResult) -> Transition:
        if ctx.device is None:
            return Transition(OperationStatus.FAILED, FailureClass.INTERNAL_ERROR, "DEVICE_MISSING")
        apply_device_observation(ctx.db, ctx.device, result, user_id=ctx.actor_user_id)
        if result.outcome_class in (OutcomeClass.CONFIRMED, OutcomeClass.ACCEPTED, OutcomeClass.UNREACHABLE):
            return Transition(OperationStatus.CONFIRMED)
        return Transition(OperationStatus.FAILED, hw_ops.failure_class_of(result.outcome_class, result.error_code),
                          result.error_code)


hw_ops.register_handler(HardwareOperationKind.VERIFY, _VerifyHandler())


def _fail_desired_unresolvable(
    db: Session, job, item: ESLUpdateJobItem, device: ESLDevice, *, message: str, stage: str, pricing,
    user_id: uuid.UUID | None, now: datetime, extra_details: dict | None = None,
) -> None:
    """
    Řízené selhání přípravy: desired obsah zařízení NEJDE určit (rozhodnutí o renderu, nebo od 8A-2B-10
    render samotný: chybí profil, font, cena...). Bez kontaktu hardware a bez tichého fallbacku: položka
    dostane explicitní chybu (řídí ji starý retry položky), zařízení stav FAILED, otevřená operace se
    zruší. Nová operace nevzniká — SET_DISPLAY bez desired otisku neexistuje (2B-6). Commituje.
    """
    item.attempts += 1
    _apply_retry_outcome(item, now=now)
    item.last_error = message
    device.sync_status = SyncStatus.OUT_OF_SYNC
    device.last_error = item.last_error
    # 8A-2B-5: desired obsah nejde určit -> dosavadní otisk už není záměr (stav FAILED).
    mark_desired_unresolvable(device, now=now)
    # 8A-2B-6: otevřená operace by doručovala obsah, který už nechceme.
    cancelled = hw_ops.cancel_open_set_display(db, device, code="DESIRED_UNRESOLVABLE", message=message, now=now)
    if cancelled is not None:
        others = [other for other in _waiting_items(db, cancelled.id) if other.id != item.id]
        project_operation_to_items(db, others, OperationStatus.CANCELLED, now=now, last_error=message)
    if pricing is not None:
        # "no_template_available": pricing resolution PROŠLA, jen chyběla šablona — desired cena
        # se nastavuje stejně jako dřív, i když se update neodešle.
        device.desired_price = float(pricing.effective_price)
    write_audit_log(
        db, tenant_id=job.tenant_id, action=AuditAction.ESL_UPDATE_FAILED,
        user_id=user_id, entity_type="ESLDevice", entity_id=str(device.id),
        store_id=device.store_id, source=job.reason, success=False, commit=False,
        system_actor=(user_id is None),
        details={
            "error": item.last_error, "stage": stage, **(extra_details or {}),
            "job_id": str(job.id), "job_item_id": str(item.id), "attempt": item.attempts,
            "item_status": item.status.value,
        },
    )
    notify_update_failed(
        db, tenant_id=job.tenant_id, device_id=str(device.id),
        hardware_id=device.hardware_id, error=item.last_error, commit=False,
    )
    _signal_retry_exhausted_if_final(db, job, item, device, stage=stage)
    db.commit()


def prepare_display_update(
    db: Session, job: "ESLUpdateJob | JobRef", item: ESLUpdateJobItem, *, user_id: uuid.UUID | None = None,
) -> uuid.UUID | None:
    """
    TRANSAKCE A (8A-2B-6) pro JEDNU položku update jobu — celá pod řádkovým zámkem zařízení, bez
    jediného volání adaptéru:
        rozhodnutí o renderu -> kanonický render -> desired otisk + verze (display_state) ->
        založení / sloučení SET_DISPLAY operace -> odkaz z položky -> COMMIT.
    Vrací ID operace, kterou má executor provést, nebo None, když pokus skončil už tady (zařízení bez
    produktu / mimo provoz, chyba konfigurace renderu, neočekávaná chyba přípravy) — výsledek položky
    je v tom případě zapsaný a commitnutý stejně jako před 2B-6.

    Opakovaná příprava téhož obsahu (probuzení retry, další job) verzi nezvedne, připojí se ke stejné
    otevřené operaci a NEzaloží nový render. Jiný obsah operaci sloučí na nový cíl.

    Tato veřejná podoba operaci jen PŘIPRAVÍ (zůstane QUEUED pro executor / Celery / recovery).
    `process_job_item` používá `_prepare_display_update(execute=True)`, která v téže transakci krok i
    převezme.
    """
    return _prepare_display_update(db, job, item, user_id=user_id)[0]


@dataclass(frozen=True)
class _RenderNeeded:
    """Průchod přípravy skončil dřív, než cokoliv zapsal: obsah pro `render_input` ještě neexistuje (ani v paměti
    procesu, ani v DB). Nese rozhodnutí průchodu, aby ho další průchod nemusel počítat znovu."""
    tenant_id: uuid.UUID
    device_id: uuid.UUID
    item_status: JobStatus
    device_state: tuple
    render_input: RenderInput
    snapshot: dict
    key: str
    encoder: object
    product_id: uuid.UUID
    template_version_id: uuid.UUID
    pricing: EffectivePricing
    background_applied: str
    fingerprint: str
    stored: "artifact_service.StoredRender | None" = None
    compliance_issues: int = 0        # 8A-2B-11B: výjimky zákonných náležitostí tohoto obsahu


def _render_state(device: ESLDevice) -> tuple:
    """Vše na řádku zařízení, z čeho vychází rozhodnutí o renderu a render profil. Změní-li se to, než se
    příprava po renderu vrátí pod zámek, rozhodnutí se zahodí a počítá se znovu."""
    return (
        device.tenant_id, device.store_id, device.assigned_product_id, device.assigned_template_id,
        device.display_width, device.display_height, tuple(device.display_colors or ()), device.device_model_id,
        device.lifecycle_status, device.provider_connection_id, device.gateway_id, device.desired_version,
        device.desired_fingerprint,
    )


# Kolikrát smí příprava zjistit, že se zařízení mezi průchody změnilo (souběžné přiřazení produktu / šablony).
_RENDER_ROUNDS = 3


_STORE_AND_RELOCK: dict = {}


def _store_and_relock_statement(count: int):
    """JEDEN příkaz: zápis `count` artefaktů (CTE, INSERT ... ON CONFLICT) + zámek zařízení a položky nad
    čerstvým stavem (pořadí zámků zařízení -> položka jako všude). Textový příkaz sestavený jednou na počet
    artefaktů (viz artifact_service.insert_ctes); sloupce se na entity mapují pozičně."""
    statement = _STORE_AND_RELOCK.get(count)
    if statement is None:
        ctes, binds = artifact_service.insert_ctes(count)
        devices, items = ESLDevice.__table__, ESLUpdateJobItem.__table__
        columns = ", ".join([f"d.{column.name}" for column in devices.c] + [f"i.{column.name}" for column in items.c])
        sql = sa_text(
            f"WITH {ctes} SELECT {columns} FROM esl_devices d JOIN esl_update_job_items i ON i.esl_device_id = d.id "
            "WHERE d.id = :relock_device_id AND i.id = :relock_item_id FOR NO KEY UPDATE OF d FOR UPDATE OF i"
        ).bindparams(*binds).columns(*devices.c, *items.c)
        statement = _STORE_AND_RELOCK[count] = (
            select(ESLDevice, ESLUpdateJobItem).from_statement(sql).execution_options(populate_existing=True)
        )
    return statement


def _relock(db: Session, device_id: uuid.UUID, item: ESLUpdateJobItem) -> ESLDevice | None:
    """Zpět pod zámky ve stejném pořadí jako všude (zařízení, pak položka), nad čerstvým stavem."""
    device = db.query(ESLDevice).filter(ESLDevice.id == device_id).populate_existing().with_for_update(key_share=True).one_or_none()
    db.refresh(item, with_for_update=True)
    return device


def _prepare_display_update(
    db: Session, job: "ESLUpdateJob | JobRef", item: ESLUpdateJobItem, *, user_id: uuid.UUID | None = None,
    device: ESLDevice | None = None, execute: bool = False, dispatch_now: bool = False,
) -> "tuple[uuid.UUID | None, hw_ops.Claim | None]":
    """
    Příprava jedné položky (viz `_prepare_display_update_locked`) + 8A-2B-10 RENDER MIMO TRANSAKCI.
    `dispatch_now` (8A-SCALE-1F): operaci neprovede volající, ale dispatcher — je splatná hned (bez lhůty na přímé
    provedení), aby ji nejbližší doplnění / tick uvolnil.

    Cena v SQL proti stavu před 2B-10:
      * obsah je v paměti procesu (běžný případ dávky)      -> +0, jediný průchod pod zámkem,
      * obsah vyrenderoval jiný proces (je v DB)            -> +1 (lookup podle render_key pod zámkem),
      * obsah ještě neexistuje                              -> +2: lookup (miss) a po renderu JEDEN příkaz, který
        zapíše artefakty (INSERT ... ON CONFLICT) a zároveň znovu zamkne zařízení a položku.
    Při miss průchod skončí dřív, než cokoliv zapíše; transakce se vrátí (zámky pryč), obsah se vyrenderuje
    bez transakce a bez zámků a příprava pokračuje pod zámkem s rozhodnutím z prvního průchodu — pokud se řádek
    zařízení mezitím nezměnil (jinak se rozhodnutí počítá znovu). Souběžná změna ceny nebo šablony zakládá
    vlastní update job, který se za tímto průchodem seřadí zámkem zařízení, takže nic nepropadne.
    Počet renderů tak určuje počet RŮZNÝCH vstupů, ne počet zařízení.
    """
    failure: Exception | None = None
    carried: _RenderNeeded | None = None
    for _ in range(_RENDER_ROUNDS):
        outcome = _prepare_display_update_locked(
            db, job, item, user_id=user_id, device=device, execute=execute, render_failure=failure, carried=carried,
            dispatch_now=dispatch_now,
        )
        if not isinstance(outcome, _RenderNeeded):
            return outcome
        need, carried = outcome, None
        item_id = sa_inspect(item).identity[0]
        db.rollback()                                    # zámky pryč, nic nebylo zapsáno
        try:
            rendered, render_ms = artifact_service.render(need.render_input, need.encoder)
        except Exception as exc:  # noqa: BLE001 — RenderError = řízené selhání; cokoliv jiného = neočekávaná chyba
            # Výsledek pokusu se zapisuje pod zámkem zařízení: průchod chybu znovu vyhodí a zpracuje ji stejně,
            # jako kdyby vznikla při přípravě (řízené selhání renderu / neočekávaná chyba s tracebackem v logu).
            failure = exc
            device = _relock(db, need.device_id, item)
            if device is None or item.status != need.item_status:
                db.rollback()
                return None, None
            continue
        count, parameters, stored = artifact_service.insert_statement(need.tenant_id, rendered, render_ms=render_ms)
        # 8A-2B-11BP: souběžný zápis téhož artefaktu jiným procesem se opakuje jednou (session je tu čistá, bez zámků).
        row = artifact_service.execute_store(
            db, _store_and_relock_statement(count),
            {**parameters, "relock_device_id": need.device_id, "relock_item_id": item_id},
        ).first()
        if row is None or row[1].status != need.item_status:
            db.rollback()                                # položku mezitím převzal někdo jiný (duplicitní doručení, sweeper)
            return None, None
        device = row[0]
        if _render_state(device) == need.device_state:
            carried = dataclass_replace(need, stored=stored)
    failure = failure or RenderError("RENDER_INPUT_UNSTABLE", "Vstup renderu se během přípravy opakovaně měnil")
    outcome = _prepare_display_update_locked(
        db, job, item, user_id=user_id, device=device, execute=execute, render_failure=failure, dispatch_now=dispatch_now,
    )
    return (None, None) if isinstance(outcome, _RenderNeeded) else outcome


def _prepare_display_update_locked(
    db: Session, job: "ESLUpdateJob | JobRef", item: ESLUpdateJobItem, *, user_id: uuid.UUID | None = None,
    device: ESLDevice | None = None, execute: bool = False, render_failure: Exception | None = None,
    carried: "_RenderNeeded | None" = None, dispatch_now: bool = False,
) -> "tuple[uuid.UUID | None, hw_ops.Claim | None] | _RenderNeeded":
    """
    Tělo `prepare_display_update` — jeden průchod pod zámkem zařízení. Vrací `(ID operace, claim)`, nebo
    `_RenderNeeded`, když artefakty obsahu ještě nejsou k dispozici (8A-2B-10): v tom případě NIC
    nezapsalo a volající (`_prepare_display_update`) transakci vrátí, obsah vyrenderuje mimo ni a průchod
    zopakuje. `render_failure` = render mimo transakci selhal; průchod ho pod zámkem zapíše jako řízené
    selhání. `carried` = rozhodnutí a vstup renderu z předchozího průchodu + artefakty právě zapsané v TÉTO
    transakci: průchod rozhodnutí nepočítá znovu (žádné SQL navíc) a rovnou zakládá operaci.

    `device` = zařízení, které volající v TÉTO transakci zamkl a čerstvě načetl
    (`lock_item_and_device`); bez něj si ho příprava zamkne sama.
    `execute=True` (8A-2B-6P): volající operaci provede hned po commitu, takže příprava rovnou převezme
    krok — lease, řádek pokusu a hranice odeslání jdou do STEJNÉHO commitu jako desired stav a operace
    (`hw_ops.claim_in_transaction`). `claim` je pak krok k provedení; None = krok převzít nešlo a
    rozhodne běžný `hw_ops.run_operation`. Adaptér se tu nevolá ani v jednom případě.
    """
    if device is None:
        # PERF-2C: řádkový zámek zařízení po celou dobu přípravy. Dvě položky (i z různých jobů/chunků/
        # workerů) pro totéž zařízení se serializují a každá počítá cílový stav z čerstvých dat
        # (populate_existing). Stejné pořadí zámků jako zbytek aplikace (device první).
        device = (
            db.query(ESLDevice)
            .filter(ESLDevice.id == item.esl_device_id)
            .populate_existing()
            .with_for_update(key_share=True)
            .one_or_none()
        )
    if device is not None and device.tenant_id != job.tenant_id:
        # Obrana do hloubky: job smí pracovat jen se zařízeními SVÉHO tenantu. Nekonzistentní
        # data (job jednoho tenantu odkazuje na zařízení jiného) se nikdy nevykreslí ani
        # nezmění — ani produkt, ani šablona cizího zařízení se nepoužijí.
        item.status = JobStatus.FAILED
        item.last_error = "Zařízení nepatří do tenantu jobu"
        db.commit()
        return None, None
    if not device or not device.assigned_product_id:
        item.status = JobStatus.FAILED
        item.last_error = "Zařízení nemá přiřazený produkt"
        db.commit()
        return None, None

    # PROMO-3A3B: JEDEN timezone-aware `now` a JEDNO rozhodnutí o ceně/promoci/kampani pro celý pokus.
    now = datetime.now(timezone.utc)

    if device.lifecycle_status != DeviceLifecycle.ACTIVE.value:
        # 8A-2B-6: běžný obsah dostává jen ACTIVE zařízení. Není to porucha doručení: žádná operace,
        # žádný incident — jen položka s důvodem a delivery backoff, aby automatické reconciliace
        # pro zařízení mimo provoz nezakládaly nový job každou minutu.
        item.attempts += 1
        item.status = JobStatus.FAILED
        item.next_retry_at = None
        item.last_error = f"Zařízení není v provozu (lifecycle {device.lifecycle_status}) — obsah se neodesílá"
        write_audit_log(
            db, tenant_id=job.tenant_id, action=AuditAction.ESL_UPDATE_FAILED, user_id=user_id,
            entity_type="ESLDevice", entity_id=str(device.id), store_id=device.store_id, source=job.reason,
            success=False, commit=False, system_actor=(user_id is None),
            details={
                "error": item.last_error, "stage": "device_not_active", "failure_class": FailureClass.LIFECYCLE_BLOCKED.value,
                "job_id": str(job.id), "job_item_id": str(item.id), "attempt": item.attempts,
                "item_status": item.status.value,
            },
        )
        register_delivery_exhausted(db, device, now=now, reason="DEVICE_NOT_ACTIVE")
        db.commit()
        return None, None

    product = db.get(Product, device.assigned_product_id) if carried is None else None

    # PROMO-3A4B bod 1: JEDNO volání sdíleného `resolve_render_decision` (pricing -> šablona ->
    # pozadí -> fingerprint), stejné jako v Campaign lifecycle reconciliaci.
    try:
        if carried is not None:
            pricing, background_applied, fingerprint = carried.pricing, carried.background_applied, carried.fingerprint
            product_id, template_version_id = carried.product_id, carried.template_version_id
        else:
            pricing, template_version, background_applied, fingerprint = resolve_render_decision(
                db, job.tenant_id, device, product, now=now,
            )
            product_id, template_version_id = product.id, template_version.id
    except RenderDecisionFailed as exc:
        # Řízené selhání (cizí tenant/store produktu, neplatná base_price, NEBO žádná použitelná
        # BASIC/PROMO/FIXED šablona) — NIKDY tichý fallback na cizí/základní data. Operace nevzniká:
        # tento pokus řídí starý retry položky (počítá se jako obchodní pokus).
        _fail_desired_unresolvable(
            db, job, item, device, message=exc.message, stage=exc.stage, pricing=exc.pricing, user_id=user_id, now=now,
        )
        return None, None

    # `pricing.effective_price` je JEDINÝ zdroj cílové ceny pro tento pokus. Desired state se
    # nastavuje před odesláním — je to záměr, nezávisle na tom, jak fyzické doručení dopadne.
    target_price = float(pricing.effective_price)
    device.desired_price = target_price

    if background_applied != pricing.background:
        logger.info(
            "ESL %s: požadované pozadí %s není zařízením podporováno (display_colors=%s) — "
            "aplikuje se %s",
            device.id, pricing.background, device.display_colors, background_applied,
        )

    content_fp = render_key_value = None
    try:
        if render_failure is not None:
            raise render_failure
        # 8A-2B-10: obsah = artefakty render pipeline. Pod zámkem se jen sestaví vstup a jeho klíč (čisté
        # CPU) a hledá se hotový obsah: paměť procesu (žádné SQL), pak lookup podle render_key (1 SQL).
        # RENDER tu nikdy neběží — při miss průchod končí, aniž cokoliv zapsal.
        if carried is not None:
            render_input, snapshot, render_key_value = carried.render_input, carried.snapshot, carried.key
            encoder, stored = carried.encoder, carried.stored
            compliance_issues = carried.compliance_issues
        else:
            # 8A-2B-11B: zákonné náležitosti počítá pricing vrstva (None = tenant je nemá zapnuté: žádný dotaz a
            # stejný vstup renderu jako dřív); renderer dostává hotové hodnoty. Data na cenovce v čase tenantu.
            compliance = pricing_service.resolve_label_compliance(
                db, job.tenant_id, device.store_id, product, pricing, now=now)
            render_input, snapshot = build_render_input(
                template_version, product, pricing, profile=render_profile_of(db, device), background=background_applied,
                compliance=compliance, rules=pricing_service.compliance_rules(db, job.tenant_id),
            )
            # Výjimky po kontrole čitelnosti (8A-2B-11BP): cenovka příliš malá pro oznámení slevy / povinné údaje.
            compliance_issues = snapshot.get("price_compliance", {}).get("issues_mask", 0)
            render_key_value = compute_render_key(render_input)
            encoder = encoder_for(adapter_key_of(device))
            stored = artifact_service.cached(job.tenant_id, render_key_value, encoder)
            if stored is None:
                stored = artifact_service.lookup(db, job.tenant_id, render_key_value, encoder, now=now)
                if stored is not None:
                    artifact_service.remember(stored, encoder)
            if stored is None:
                return _RenderNeeded(
                    tenant_id=job.tenant_id, device_id=device.id, item_status=item.status, device_state=_render_state(device),
                    render_input=render_input, snapshot=snapshot, key=render_key_value, encoder=encoder,
                    product_id=product_id, template_version_id=template_version_id, pricing=pricing,
                    background_applied=background_applied, fingerprint=fingerprint, compliance_issues=compliance_issues,
                )
        snapshot["render_key"] = render_key_value
        # 8A-2B-5: JEDINÉ místo, kde vzniká desired obsah. Stejný obsah (retry, requeue, opakovaný
        # job) verzi nezvedne. Otisk = otisk kanonických pixelů (vzorec beze změny).
        content_fp = stored.content_fingerprint
        content_changed = set_desired_content(device, content_fp, required=required_confirmation_level_of(device), now=now)
        if device.price_compliance_issues != compliance_issues:
            device.price_compliance_issues = compliance_issues      # výjimky patří k desired obsahu (čítače souhrnu)
        # Všechny změny zařízení jsou hotové dřív, než se začnou zapisovat řádky operace: řádek zařízení
        # tak dostane v této transakci jediný UPDATE (i když sloučení operace vynutí flush už teď).
        drop_stale_legacy_in_sync(device)

        # 8A-2B-11: MÍSTO VZNIKU SET_DISPLAY operace. V prodejně mimo LIVE (SHADOW / PAUSED) proběhlo vše až sem —
        # cena, rozhodnutí o renderu, artefakty, desired otisk a verze — ale hardware operace NEvznikne.
        # Prodejna v LIVE nestojí žádný dotaz na zařízení (store_mode_lookup); závazně rozhoduje ještě admission.
        mode = store_mode_lookup.mode_of(db, device.store_id)
        if mode != store_mode.LIVE:
            _finish_in_store_mode(
                db, job, item, device, mode, now=now, fingerprint=fingerprint, pricing=pricing, stored=stored,
                snapshot=snapshot, product_id=product_id, template_version_id=template_version_id,
                content_changed=content_changed,
            )
            db.commit()
            if carried is not None:
                artifact_service.remember(stored, encoder)
            return None, None

        if (job.reason in REFRESH_REASONS and device.confirmed_fingerprint is not None
                and device.confirmed_fingerprint == content_fp and device.display_sync_state == "IN_SYNC"):
            # 8A-2B-11B / 11BP (ADR 8A-2B-11BP/2): dorovnání po změně pravidel nebo údajů produktu není požadavek
            # „pošli znovu“. Přeskočit smí JEN zařízení, jehož POTVRZENÝ otisk se rovná novému požadovanému otisku
            # (stav IN_SYNC): displej prokazatelně ukazuje přesně tento obraz. Shoda s minulým POŽADOVANÝM otiskem
            # nestačí — DRIFT, UNCONFIRMED, UNKNOWN, PENDING i FAILED jdou dál běžnou cestou (operace / ověření).
            device.applied_fingerprint = fingerprint
            device.applied_promo = bool(pricing.promo_active)
            item.hardware_operation_id = None
            item.status = JobStatus.SUCCESS
            item.next_retry_at = None
            item.completed_at = now
            db.commit()
            if carried is not None:
                artifact_service.remember(stored, encoder)
            return None, None

        # 8A-2B-6P: každý řádek se zapisuje JEDNOU. Nová operace se jen sestaví (`defer_insert`), doplní
        # (payload, parametry, případně lease a hranice odeslání) a nové řádky — render, operace, pokus —
        # odejdou JEDNÍM příkazem (`hw_ops.insert_rows`); zařízení a položku zapíše flush při commitu.
        operation, new_target = hw_ops.upsert_set_display(db, device, now=now, created_by=user_id, defer_insert=True)
        created = sa_inspect(operation).transient
        if new_target and operation.generation == 1 and operation.attempt_seq == 0 and item.attempts >= item.max_attempts:
            # Ruční retry položky, která svůj rozpočet už vyčerpala: operátorský zásah = PRÁVĚ JEDNO
            # další odeslání (stejně jako před 2B-6), ne nový plný rozpočet automatických opakování.
            operation.max_attempts = 1
        new_rows: list[tuple[type, dict]] = []
        if new_target:
            # Přechodný payload (do 2B-10): uložený render PŘESNĚ pro cíl operace. Opakované odeslání
            # téhož cíle ho používá znovu — nový řádek vzniká jen s novým cílem.
            render_id = uuid.uuid4()
            new_rows.append((ESLRender, {
                "id": render_id, "tenant_id": job.tenant_id, "esl_device_id": device.id,
                "template_version_id": template_version_id, "product_id": product_id, "image_format": "PNG",
                "rendered_data": snapshot, "canonical_artifact_id": stored.canonical.id,
            }))
            if not created:
                # Sloučená (už existující) operace: render musí být v DB dřív, než na něj její řádek odkáže.
                hw_ops.insert_rows(db, new_rows)
                new_rows = []
            operation.render_id = render_id
            operation.canonical_artifact_id = stored.canonical.id
            operation.wire_artifact_id = stored.wire.id if stored.wire is not None else None
        # Korelace s obchodním rozhodnutím: applied_fingerprint / applied_promo se na zařízení zapíšou
        # až po PŘIJETÍ příkazu (viz _apply_business_fingerprint). Žádný obsah ani tajemství.
        readback = None if new_target else (operation.parameters or {}).get("readback")
        operation.parameters = {
            "render_fingerprint": fingerprint, "promo_active": bool(pricing.promo_active), "target_price": target_price,
            "source": job.reason,
        }
        if readback:
            # 8A-SCALE-1F: další job na TÝŽ obsah nesmí vynulovat čítače nesouhlasů čtení (nejvýš 1 opakované odeslání).
            operation.parameters["readback"] = readback
        # 8A-2B-7: třída priority podle zdroje záměru. Nový cíl ji určuje znovu (čerstvá změna); další
        # job na TÝŽ obsah ji smí jen zvýšit (ruční požadavek na obsah, který čeká jako údržba).
        priority = priority_for(HardwareOperationKind.SET_DISPLAY, source=job.reason)
        operation.priority = priority if new_target else min(operation.priority, priority)
        if (dispatch_now and not execute and operation.status == OperationStatus.QUEUED.value
                and operation.lease_token is None and (operation.next_attempt_at is None or operation.next_attempt_at > now)):
            # 8A-SCALE-1F: operaci provede dispatcher (hromadná cesta) — lhůta na přímé provedení se nečeká.
            operation.next_attempt_at = now
        claim = attempt = None
        if execute:
            # Převzetí kroku + hranice odeslání ve STEJNÉ transakci (zámek zařízení držíme, operace je
            # naše nová nebo zamčená). Kanonický obraz je v ruce — uložený render se znovu nenačítá.
            claimed = hw_ops.claim_in_transaction(
                db, operation, device, now=now,
                image=CanonicalImage(data=stored.canonical_data, format="PNG", width=render_input.profile.width,
                                     height=render_input.profile.height),
                payload=stored.payload,
            )
            if isinstance(claimed, hw_ops.Suppressed):
                # 8A-2B-11: admission (autoritativní čtení režimu pod advisory zámkem) říká, že prodejna není
                # LIVE — nápověda procesu byla zastaralá. Operace nevznikne: nová se nevloží, sloučená existující
                # se zruší; render už vložený pro sloučenou operaci zůstává jako doklad desired obsahu.
                if created:
                    hw_ops.insert_rows(db, new_rows)
                _finish_in_store_mode(
                    db, job, item, device, claimed.mode, now=now, fingerprint=fingerprint, pricing=pricing, stored=stored,
                    snapshot=snapshot, product_id=product_id, template_version_id=template_version_id,
                    content_changed=False, render_id=operation.render_id,
                )
                db.commit()
                if carried is not None:
                    artifact_service.remember(stored, encoder)
                return None, None
            if claimed is hw_ops.DEFERRED:
                claim = hw_ops.DEFERRED  # vstupní kontrola dispatcheru krok nepustila: operace počká na tick
            elif claimed is not None:
                claim, attempt = claimed
        if created:
            new_rows.append((HardwareOperation, hw_ops.column_values(operation)))
        else:
            db.flush()  # UPDATE sloučené operace (zamčený řádek) před pokusem, který nese její nové číslo
        if attempt is not None:
            new_rows.append((HardwareOperationAttempt, hw_ops.column_values(attempt)))
        # Operace (a pokus) musí existovat dřív, než na ně při commitu odkáže položka (cizí klíče).
        hw_ops.insert_rows(db, new_rows)
        item.render_id = operation.render_id
        item.hardware_operation_id = operation.id
        item.status = JobStatus.PROCESSING
        item.next_retry_at = None
        if (dispatch_now and not execute and OperationStatus(operation.status) in _ITEM_STATUS_BY_OPERATION
                and (operation.lease_token is None or operation.lease_expires_at is None or operation.lease_expires_at <= now)):
            # 8A-SCALE-1F: hromadná cesta. Otevřená operace téhož obsahu, kterou dispatcher hned nevezme (čeká na
            # ověření, konektivitu nebo svůj termín), se do položky promítne hned — jako `_project_idle_operation`
            # na přímé cestě. Jinak by položka zůstala PROCESSING až do dalšího kroku operace (u ACCEPTED bez
            # termínu ověření napořád).
            status = OperationStatus(operation.status)
            project_operation_to_items(db, [item], status, now=now, last_error=operation.failure_message,
                                       next_attempt_at=operation.next_attempt_at)
            if status in (OperationStatus.RETRY_WAIT, OperationStatus.VERIFY_REQUIRED):
                db.info.setdefault(_OPERATION_OWNED_WAKEUPS, set()).add(item.id)   # termín operace uvolní dispatcher
        operation_id = operation.id
        # Desired obsah + trvalá operace (a s `claim` i lease, pokus a hranice odeslání) jsou
        # v PostgreSQL DŘÍV, než se osloví hardware. Selže-li commit, žádné I/O nenastane; selže-li
        # později I/O, záměr i operace zůstávají — po hranici odeslání je dalším krokem ověření.
        db.commit()
        if carried is not None:
            # Artefakty zapsané touto transakcí jsou teď trvalé: další zařízení se stejným vstupem je vezme z paměti.
            artifact_service.remember(stored, encoder)
        return operation_id, claim
    except RenderError as exc:
        # 8A-2B-10: obsah nejde vykreslit (profil modelu, font, asset, cena, šablona). Explicitní selhání
        # bez kontaktu hardware; žádný náhradní obraz. Rollback zahodí rozdělané změny tohoto průchodu.
        db.rollback()
        db.query(ESLDevice.id).filter(ESLDevice.id == device.id).with_for_update(key_share=True).first()
        _fail_desired_unresolvable(
            db, job, item, device, message=f"Cenovku nelze vykreslit: {exc.message} [{exc.code}]"[:500],
            stage="render_failed", pricing=pricing, user_id=user_id, now=now,
            extra_details={"error_code": exc.code, "failure_class": FailureClass.PAYLOAD_UNAVAILABLE.value,
                           "normalized_failure": "CONFIG_ERROR"},
        )
        return None, None
    except Exception as exc:  # noqa: BLE001
        if render_key_value is not None:
            artifact_service.forget(job.tenant_id, render_key_value)  # ať další pokus čte artefakty z DB
        # KRITICKÉ: po neúspěšném flush/commit je Session ve stavu "rolled back" — nejdřív rollback,
        # teprve pak lze se session dál pracovat.
        db.rollback()
        # PERF-2C: rollback uvolnil zámek zařízení — znovu ho vzít, ať zápis výsledku pokusu zůstane
        # serializovaný s ostatními workery (stejné pořadí zámků: device první).
        db.query(ESLDevice.id).filter(ESLDevice.id == device.id).with_for_update(key_share=True).first()
        # Desired state má odrážet záměr backendu bez ohledu na to, jak pokus dopadl.
        device.desired_price = target_price
        if content_fp is not None:
            set_desired_content(device, content_fp, required=required_confirmation_level_of(device), now=now)
            drop_stale_legacy_in_sync(device)
        # Příprava se nezdařila dřív, než vznikla operace: pokus řídí starý retry položky.
        item.attempts += 1
        _apply_retry_outcome(item, now=now)
        item.last_error = str(exc)[:500]
        device.last_error = item.last_error
        # OPS-2: neočekávaná výjimka (render/DB) — traceback do logu s IDs.
        logger.exception(
            "esl_update_unexpected_error",
            extra={
                "tenant_id": str(job.tenant_id), "job_id": str(job.id), "job_item_id": str(item.id),
                "device_id": str(device.id), "product_id": str(device.assigned_product_id),
                "attempt": item.attempts, "item_status": item.status.value,
            },
        )
        write_audit_log(
            db, tenant_id=job.tenant_id, action=AuditAction.ESL_UPDATE_FAILED,
            user_id=user_id, entity_type="ESLDevice", entity_id=str(device.id),
            store_id=device.store_id, source=job.reason, success=False, commit=False,
            system_actor=(user_id is None),
            details={
                "error": item.last_error, "stage": "unexpected_error",
                "job_id": str(job.id), "job_item_id": str(item.id), "attempt": item.attempts,
                "item_status": item.status.value,
            },
        )
        _signal_retry_exhausted_if_final(db, job, item, device, stage="unexpected_error")
        db.commit()
        return None, None


def _finish_in_store_mode(
    db: Session, job, item: ESLUpdateJobItem, device: ESLDevice, mode: str, *, now: datetime, fingerprint: str,
    pricing: EffectivePricing, stored, snapshot: dict, product_id, template_version_id, content_changed: bool,
    render_id: uuid.UUID | None = None,
) -> None:
    """
    8A-2B-11: konec přípravy v prodejně mimo LIVE. Desired stav zařízení (otisk, verze, cena) je zapsaný a
    artefakty obsahu existují — hardware operace ale nevzniká a nic se neodesílá. Volá se pod zámkem zařízení;
    necommituje.

    - otevřená SET_DISPLAY operace (vznikla před přepnutím a nikdo ji nedrží) se zruší i s čekajícími položkami,
    - nový desired obsah dostane řádek `esl_renders` (odkaz na kanonický artefakt: náhled cenovky, ochrana
      artefaktu před GC a produkt pro cenovou historii),
    - obchodní rozhodnutí (applied_fingerprint / applied_promo) se považuje za ZPRACOVANÉ přípravou: kampaňová
      reconciliace tak pro zařízení nezakládá každou minutu nový job; fyzické doručení po návratu do LIVE řídí
      výhradně rozdíl desired != confirmed (store_mode_service.run_catchup),
    - položka končí CANCELLED s důvodem STORE_MODE_* (není to selhání: viz `recompute_job_status`).
    """
    reason = store_mode.item_reason(mode)
    cancel_display_update_for(db, device, code=store_mode.block_code(mode), message=reason, now=now)
    if render_id is None and content_changed:
        render_id = uuid.uuid4()
        hw_ops.insert_rows(db, [(ESLRender, {
            "id": render_id, "tenant_id": job.tenant_id, "esl_device_id": device.id,
            "template_version_id": template_version_id, "product_id": product_id, "image_format": "PNG",
            "rendered_data": snapshot, "canonical_artifact_id": stored.canonical.id,
        })])
    device.applied_fingerprint = fingerprint
    device.applied_promo = bool(pricing.promo_active)
    if render_id is not None:
        item.render_id = render_id
    item.hardware_operation_id = None
    item.status = JobStatus.CANCELLED
    item.next_retry_at = None
    item.completed_at = now
    item.last_error = reason[:500]


def _project_idle_operation(db: Session, operation_id: uuid.UUID, item_id: uuid.UUID) -> None:
    """Běh neudělal žádný krok (operace čeká na svůj termín, nebo ji drží jiný executor): položka
    dostane aktuální stav operace. Čeká-li operace na termín, probudí ji task SAMOTNÉ operace —
    starý retry položky by ji jen budil dřív, než smí odeslat (např. RATE_LIMITED s retry_after)."""
    now = datetime.now(timezone.utc)
    row = db.query(
        HardwareOperation.status, HardwareOperation.next_attempt_at, HardwareOperation.failure_message,
        HardwareOperation.device_id,
    ).filter(HardwareOperation.id == operation_id).first()
    if row is None or OperationStatus(row.status) not in _ITEM_STATUS_BY_OPERATION:
        db.rollback()  # operaci právě drží executor — výsledek do položky promítne on
        return
    status = OperationStatus(row.status)
    db.query(ESLDevice.id).filter(ESLDevice.id == row.device_id).with_for_update(key_share=True).first()
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.id == item_id).populate_existing().with_for_update().first()
    if item is None or item.status != JobStatus.PROCESSING:
        db.rollback()
        return
    project_operation_to_items(db, [item], status, now=now, last_error=row.failure_message, next_attempt_at=row.next_attempt_at)
    db.commit()
    if status in (OperationStatus.RETRY_WAIT, OperationStatus.VERIFY_REQUIRED, OperationStatus.WAITING_CONNECTIVITY):
        # 8A-2B-7: termín operace uvolní dispatcher — žádný task na operaci ani retry položky.
        db.info.setdefault(_OPERATION_OWNED_WAKEUPS, set()).add(item_id)


def process_job_item(
    db: Session, job: "ESLUpdateJob | JobRef", item: ESLUpdateJobItem, *, user_id: uuid.UUID | None = None,
    device: ESLDevice | None = None, direct: bool = True,
) -> None:
    """
    Zpracuje PRÁVĚ JEDNU položku (ESLUpdateJobItem) update jobu. NEDOTÝKÁ se žádné jiné položky
    stejného jobu a NEAGREGUJE job.status (to dělá volající přes `recompute_job_status`).

    8A-2B-6 — dvě oddělené fáze:
      1) příprava (`_prepare_display_update`): obchodní příprava + desired stav + trvalá SET_DISPLAY
         operace + převzetí kroku (lease, pokus, hranice odeslání) v JEDNÉ transakci, která se commitne
         PŘED jakýmkoliv I/O,
      2) `hw_ops.run_operation`: fyzické provedení téže operace (I/O mimo transakci, okamžité ověření
         readbackem, finalizace). Stejný executor používá Celery i recovery sweep.
    Výsledek do položky zapíše finalizace operace (`_SetDisplayHandler`). Selže-li běh executoru
    výjimkou, položka zůstává PROCESSING a operace (s lease) v PostgreSQL — převezme ji recovery
    sweep, po hranici odeslání vždy nejdřív ověřením.

    Volající je zodpovědný za to, že item je ve stavu, který má smysl zpracovávat (QUEUED/RETRYING),
    a drží zámek zařízení a položky (`lock_item_for_processing`). RETRYING položka s odkazem na
    operaci tudy jen PROBOUZÍ tutéž operaci (`wake`) — druhá fyzická cesta nevzniká.

    USER ATTRIBUTION (viz claude/user-attribution-esl.md): `user_id=None` = explicitní systémový záměr
    nebo automatický retry — do auditu jde `system_actor=(user_id is None)`.

    8A-2B-6P: `job` smí být i `JobRef` (snímek jobu ze smyčky přes položky) a `device` zařízení, které
    volající v této transakci zamkl a načetl (`lock_item_and_device`) — obojí jen šetří opakované čtení.
    Stav, který položce zapsala finalizace, vrací `settled_item_state` bez dalšího dotazu.

    8A-SCALE-1F (ADR 8A-SCALE-1F/2): `direct=False` = HROMADNÁ cesta (část dávky ve frontě `updates`). Proběhne jen
    fáze 1 — operace zůstane QUEUED a splatná hned; fyzicky ji provede executor, kterému ji férově uvolní dispatcher
    (doplnění slotů / tick). Část dávky tak nedrží zámek rozpočtů ani nečeká na hardware: příprava běží souběžně
    ve všech procesech a o pořadí odeslání rozhoduje JEDNO místo. Položka zůstává PROCESSING, výsledek do ní
    zapíše finalizace operace stejně jako u přímé cesty.
    """
    job_id = job.id if isinstance(job, JobRef) else sa_inspect(job).identity[0]
    item_id = sa_inspect(item).identity[0]
    if not direct:
        _prepare_display_update(db, job, item, user_id=user_id, device=device, dispatch_now=True)
        return
    _begin_item_tracking(db, item_id)
    settled = False
    try:
        operation_id, claim = _prepare_display_update(db, job, item, user_id=user_id, device=device, execute=True)
        if operation_id is None:
            return
        try:
            if claim is hw_ops.DEFERRED:
                # 8A-2B-7: operaci teď nelze fyzicky provést (circuit / rozpočet) — zůstává trvalá,
                # položka dostane její stav a uvolní ji dispatcher. Žádné I/O, žádný druhý pokus o claim.
                _project_idle_operation(db, operation_id, item_id)
                settle_job_statuses(db, skip=job_id)
                settled = True
                return
            run = hw_ops.run_operation(
                db, operation_id, wake=claim is None, actor_user_id=user_id, schedule_wakeup=False,
                resend_if_unconfirmed=True, claim=claim,
            )
            if run.steps == 0:
                _project_idle_operation(db, operation_id, item_id)
            elif run.status == OperationStatus.CONFIRMED.value and run.submits and not run.queries:
                # Connection s nižší požadovanou úrovní: odeslání samo operaci potvrdilo. Nezávislý
                # readback (telemetrie, skutečný obsah) se přesto provede — jako pozorování, mimo operaci.
                observed = db.get(ESLDevice, db.query(HardwareOperation.device_id).filter(HardwareOperation.id == operation_id).scalar())
                if observed is not None:
                    confirm_device_state(db, observed, user_id=user_id, emit_mismatch=False)
                    db.commit()
            settle_job_statuses(db, skip=job_id)
            settled = True
        except Exception:  # noqa: BLE001 — operace je trvalá; převezme ji recovery sweep
            db.rollback()
            logger.exception(
                "hardware_operation_run_failed",
                extra={"tenant_id": str(job.tenant_id), "job_id": str(job_id), "job_item_id": str(item_id),
                       "operation_id": str(operation_id)},
            )
    finally:
        # Stav položky zapsaný finalizací platí jen po běhu, který doběhl bez výjimky (jinak se čte z DB).
        _end_item_tracking(db, discard=not settled)


def run_operation_and_settle(db: Session, operation_id: uuid.UUID, **kwargs) -> "hw_ops.RunResult":
    """Executor + přepočet stavu dotčených update jobů. Pro cesty mimo `process_job_item` (Celery task
    operace, recovery sweep, požadavek operátora)."""
    run = hw_ops.run_operation(db, operation_id, **kwargs)
    settle_job_statuses(db)
    # 8A-SCALE-1F: operace doběhla (jakýkoli výsledek) -> její slot rozpočtu je volný; doplní se hned, ne až tickem.
    dispatch_signal.request_refill(run.group_id)
    return run


def dispatch_hardware_operations(db: Session, *, now: datetime | None = None, **tick_options) -> "hardware_dispatcher.TickResult":
    """
    8A-2B-7: JEDEN ohraničený tick dispatcheru (app/services/hardware_dispatcher.py) — jediná periodická
    cesta, kterou se čekající hardware operace dostávají k executoru: splatné QUEUED / RETRY_WAIT /
    ověření, WAITING_CONNECTIVITY po zavření circuitu a operace s propadlým lease. Uvolní nejvýš tolik
    operací, kolik dovolují rozpočty; ostatní zůstávají trvalé v PostgreSQL.

    Uvolněnou operaci v režimu `inline` (pytest) rovnou provede stejným executorem; jinak pro ni pošle
    zprávu s jejím ID a tokenem lease (nikdy víc zpráv než uvolněných operací).
    """
    if settings.ESL_UPDATE_DISPATCH == "inline":
        def release(operation_id: uuid.UUID, token: uuid.UUID) -> None:
            run_operation_and_settle(db, operation_id, dispatch_token=token)
    else:
        release = hw_ops.enqueue_dispatched_operation
    return hardware_dispatcher.dispatch_tick(db, release, now=now, **tick_options)


def refill_hardware_operations(db: Session, group_id: uuid.UUID, *, now: datetime | None = None, **tick_options) -> "hardware_dispatcher.TickResult":
    """8A-SCALE-1F: DOPLNĚNÍ volných slotů jedné skupiny rozpočtu (provider connection) — stejný férový výběr a stejné
    zveřejnění jako tick (`dispatch_hardware_operations`), jen bez sweepu. Spouští ho signál z executoru."""
    if settings.ESL_UPDATE_DISPATCH == "inline":
        def release(operation_id: uuid.UUID, token: uuid.UUID) -> None:
            run_operation_and_settle(db, operation_id, dispatch_token=token)
    else:
        release = hw_ops.enqueue_dispatched_operation
    return hardware_dispatcher.refill(db, release, group_id, now=now, **tick_options)


def recover_hardware_operations(db: Session, *, now: datetime | None = None) -> dict:
    """Recovery hardware operací (ztracená zpráva, propadlý lease, splatný retry / ověření). Od 8A-2B-7
    ji dělá tick dispatcheru — ohraničeně a v mezích rozpočtů; vrací jeho počítadla."""
    return dispatch_hardware_operations(db, now=now).as_dict()


def recompute_job_status(db: Session, job: ESLUpdateJob) -> None:
    """
    Přepočítá job.status z AKTUÁLNÍCH stavů jeho items — jediný zdroj pravdy,
    žádný samostatný "any_failed" flag, který by se s items mohl rozejít:
      - všechny items SUCCESS                              -> job SUCCESS (terminální)
      - aspoň jeden item ještě čeká/zpracovává se (QUEUED/
        PROCESSING/RETRYING)                                -> job zůstává RETRYING (NENÍ terminální,
                                                               ještě má šanci uspět, completed_at se nenastavuje)
      - jinak (všechny items terminální, ne všechny SUCCESS) -> job FAILED (terminální)

    Volá se jak po zpracování celého jobu (`process_update_job`), tak po
    zpracování jediné položky asynchronním Celery retry (`process_esl_update_job_item`)
    nebo manuálním `retry_job_item` — vždy nad ČERSTVĚ načtenými items, aby
    agregace odrážela i změny provedené jinou položkou/procesem mezitím.

    `populate_existing()` je záměrné: pokud mezi voláními této funkce ve
    STEJNÉM procesu proběhl automatický retry přes JINOU DB session (typicky
    Celery `task_always_eager=True` v testech — task poběží synchronně, ale
    ve vlastní `SessionLocal()`), SQLAlchemy identity map by jinak vrátila už
    dříve načtený (a teď zastaralý) Python objekt itemu místo jeho aktuálního
    stavu z DB, a agregace by mohla omylem přepsat už committnutý výsledek
    zpátky na starý stav. V produkci (samostatný worker proces) k tomu dojít
    nemůže, ale toto je levná pojistka i tak.

    PERF-2C: řádek jobu se NEJDŘÍV zamkne — souběžné chunky/retry téhož jobu jinak mohly spočítat
    stav ze starého snímku a přepsat novější výsledek (lost update: job navždy PROCESSING). Pod
    zámkem (READ COMMITTED) čte druhý přepočet už všechny committnuté položky. Volá se vždy po
    commitu položky, takže zámek jobu se nebere při držení zámku zařízení/položky.
    """
    db.query(ESLUpdateJob).filter(ESLUpdateJob.id == job.id).populate_existing().with_for_update().one()
    # 8A-SCALE-1F (ADR 8A-SCALE-1F/8): stavy položek se AGREGUJÍ v databázi (jeden příkaz jako dřív, ale pár řádků
    # místo všech položek jobu). Přepočet běží po každé dokončené operaci POD ZÁMKEM řádku jobu — u jobu s 500
    # položkami se dřív načítalo 500 ORM objektů na každou z nich: zámek jobu se držel desítky ms, finalizace téhož
    # jobu se na něm řadily (SCALE-1F vývojový běh: průměr 31 ms, max 1,1 s) a executor trávil čas v Pythonu.
    counts = db.execute(
        select(ESLUpdateJobItem.status,
               and_(ESLUpdateJobItem.status == JobStatus.CANCELLED,
                    func.coalesce(ESLUpdateJobItem.last_error, "").like("STORE_MODE_%")).label("store_mode"),
               func.count())
        .where(ESLUpdateJobItem.job_id == job.id).group_by(ESLUpdateJobItem.status, sa_text("2"))
    ).all()
    item_statuses = {status for status, _store_mode, _count in counts}
    if item_statuses <= {JobStatus.SUCCESS}:
        job.status = JobStatus.SUCCESS
        job.completed_at = datetime.now(timezone.utc)
    elif item_statuses & {JobStatus.QUEUED, JobStatus.PROCESSING}:
        # PERF-2C: jiné chunky tohoto jobu ještě neproběhly (asynchronní dispatch) — job se zpracovává.
        # Synchronní cesty (process_update_job, retry) sem nikdy nevedou: zpracují všechny položky.
        job.status = JobStatus.PROCESSING
    elif JobStatus.RETRYING in item_statuses:
        job.status = JobStatus.RETRYING
    elif all(status == JobStatus.SUCCESS or store_mode for status, store_mode, _count in counts):
        # 8A-2B-11: položky, které skončily jen proto, že prodejna není LIVE (desired stav je připravený,
        # nic se neodeslalo), nejsou selhání — job je CANCELLED, ne FAILED.
        job.status = JobStatus.CANCELLED
        job.completed_at = datetime.now(timezone.utc)
    else:
        job.status = JobStatus.FAILED
        job.completed_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(job)


def _cancelled_by_store_mode(item: ESLUpdateJobItem) -> bool:
    return item.status == JobStatus.CANCELLED and (item.last_error or "").startswith("STORE_MODE_")


def _schedule_automatic_retry_if_needed(
    job_id: uuid.UUID, item_id: uuid.UUID, item_status: JobStatus, attempts: int, *, db: Session | None = None,
) -> None:
    """
    Po zpracování položky naplánuje další automatický pokus přes Celery, pokud
    položka skončila v RETRYING (dočasné selhání, attempts < max_attempts —
    viz `process_job_item`, kde se RETRYING nastavuje výhradně v tomto případě).

    Lazy import kvůli cyklické závislosti worker.py <-> esl_update_service.py
    (`app/worker.py` importuje `process_update_job`/`confirm_device_state` z
    tohoto modulu). Tento modul naopak potřebuje Celery task z workeru jen
    v okamžiku plánování retry, ne při importu — stejný vzor pozdního importu
    už `app/worker.py` sám používá v `activate_scheduled_prices`.

    8A-2B-6: u položky s hardware operací je tento task jen PROBUZENÍ operace (viz hlavička modulu).
    Když operace čeká na vlastní termín a probuzení už má naplánované sama
    (`_project_idle_operation`), další retry položky se neplánuje.
    """
    if item_status != JobStatus.RETRYING:
        return
    if db is not None and item_id in db.info.get(_OPERATION_OWNED_WAKEUPS, ()):
        db.info[_OPERATION_OWNED_WAKEUPS].discard(item_id)
        return
    from app.worker import schedule_item_retry
    schedule_item_retry(job_id, item_id, attempts)


def process_update_job(db: Session, job: ESLUpdateJob, *, user_id: uuid.UUID | None = None) -> ESLUpdateJob:
    """
    Zpracuje VŠECHNY dosud nedokončené položky jobu (QUEUED/PROCESSING/RETRYING),
    item po itemu, přes `process_job_item`. Vhodné pro MVP i pro první (synchronní)
    pokus v produkci — voláno přímo z API vrstvy (assign/update), z ERP sync a
    z naplánovaných cenových změn (worker.py::activate_scheduled_prices).

    Pokud po zpracování zůstane některá položka v RETRYING (dočasné selhání,
    attempts < max_attempts), NAPLÁNUJE se pro ni automatický další pokus přes
    Celery (`_schedule_automatic_retry_if_needed`) — tak automatický retry
    funguje i pro joby zpracované touto synchronní cestou, ne jen pro ty
    spuštěné přes `app.worker.process_esl_update_job`.
    """
    job.status = JobStatus.PROCESSING
    db.commit()

    # 8A-2B-6P: smyčka pracuje se snímkem jobu a s prostými hodnotami položek (id, zařízení, stav).
    # ORM objekty by po každém commitu expirovaly a stály SELECT na job i položku u každého zařízení.
    ref = JobRef(job.id, job.tenant_id, job.reason)
    rows = (
        db.query(ESLUpdateJobItem.id, ESLUpdateJobItem.esl_device_id, ESLUpdateJobItem.status)
        .filter(ESLUpdateJobItem.job_id == ref.id)
        .all()
    )

    for item_id, device_id, status in rows:
        if status not in PROCESSABLE_ITEM_STATUSES:
            # Item je už v terminálním stavu (SUCCESS, nebo definitivně FAILED po
            # vyčerpání retry) — přeskočit. Ostatní (např. už úspěšná zařízení ve
            # stejném jobu) se znovu neposílají (spec bod 5-6 zprávy).
            continue

        # PERF-2C: `rows` je snímek ze začátku (u velkého jobu i minuty starý). Položku mohl mezitím
        # dokončit jiný proces (async chunk, stale-QUEUED redispatch, retry) — pod zámkem device ->
        # item se znovu ověří stav, takže se žádná položka nepošle na zařízení podruhé.
        locked = lock_item_and_device(db, ref.id, item_id, statuses=PROCESSABLE_ITEM_STATUSES, device_id=device_id)
        if locked is None:
            continue
        item, device = locked
        process_job_item(db, ref, item, user_id=user_id, device=device)
        item_status, attempts = settled_item_state(db, item)
        _schedule_automatic_retry_if_needed(ref.id, item_id, item_status, attempts, db=db)

    recompute_job_status(db, job)
    return job


# =====================================================================================
# PERF-2C: hromadný dispatch update jobů (campaign / ERP / promo / plánované ceny).
#
# Záměr (job + items) je VŽDY nejdřív commitnutý v DB (create_update_job) — to je trvalý
# "outbox". `dispatch_update_jobs` pak:
#   - inline (ESL_UPDATE_DISPATCH=inline): zpracuje joby hned kanonickým `process_update_job`
#     (dosavadní chování; pytest prostředí),
#   - async (produkce): rozdělí QUEUED položky do ohraničených chunků (ESL_UPDATE_CHUNK_SIZE)
#     a každý chunk pošle jako JEDNU Celery zprávu na frontu `updates` — žádná exploze zpráv,
#     paralelismus = počet procesů update workeru (ne velikost fan-outu).
# Ztracená zpráva / pád workeru / nedostupný broker: položka zůstává QUEUED v DB a
# `redispatch_stale_queued_items` (beat, každou minutu) ji po STALE_QUEUED_GRACE pošle znovu.
#
# Pořadí a stale výsledky na úrovni zařízení: `process_job_item` zamyká řádek zařízení
# (SELECT ... FOR UPDATE) a cílový stav (cena/šablona/pozadí) počítá VŽDY až při zpracování
# z aktuálních dat (`resolve_render_decision`) — dvě souběžné položky pro totéž zařízení se
# serializují a pozdější vždy aplikuje aktuální stav; starý chunk/retry nemůže přepsat novější
# záměr, protože žádný "cílový stav z doby vzniku jobu" nenese. Duplicitní doručení (redelivery,
# dvojí dispatch) je no-op: položka se zpracuje jen ve stavu QUEUED/RETRYING pod zámkem.
# =====================================================================================

STALE_QUEUED_GRACE = timedelta(minutes=10)
STALE_QUEUED_BATCH = 5000


def dispatch_update_jobs(db: Session, job_ids: list[uuid.UUID], *, user_id: uuid.UUID | None = None) -> dict:
    job_ids = list(dict.fromkeys(job_ids))
    if not job_ids:
        return {"mode": settings.ESL_UPDATE_DISPATCH, "jobs": 0}
    if settings.ESL_UPDATE_DISPATCH == "inline":
        for job_id in job_ids:
            job = db.get(ESLUpdateJob, job_id)
            if job is None:
                continue
            if user_id is None:
                process_update_job(db, job)  # stejná signatura volání jako dřívější inline cesty
            else:
                process_update_job(db, job, user_id=user_id)
        return {"mode": "inline", "jobs": len(job_ids)}
    rows = (
        db.query(ESLUpdateJobItem.job_id, ESLUpdateJobItem.id, ESLDevice.store_id)
        .join(ESLDevice, ESLDevice.id == ESLUpdateJobItem.esl_device_id)
        .filter(ESLUpdateJobItem.job_id.in_(job_ids), ESLUpdateJobItem.status == JobStatus.QUEUED)
        .order_by(ESLUpdateJobItem.job_id, ESLUpdateJobItem.id)
        .all()
    )
    db.rollback()
    return {**_enqueue_item_chunks(interleave_by_store(rows), user_id=user_id), "jobs": len(job_ids)}


def interleave_by_store(rows) -> list[list[str]]:
    """
    8A-SCALE-1F (ADR 8A-SCALE-1F/3): pořadí položek hromadné změny / prvního doručení tak, aby se PRODEJNY STŘÍDALY
    (round-robin: jedna položka z každé prodejny, pak znovu), ne prodejna po prodejně. Části dávky (≤ 200 položek)
    se pak řežou z tohoto pořadí, takže už první části zakládají operace pro všechny prodejny a žádná nečeká, až se
    odbaví ty před ní. `rows` = [(job_id, item_id, store_id)]; uvnitř prodejny se pořadí zachovává. Deterministické.
    """
    queues: dict = {}
    for job_id, item_id, store_id in rows:
        queues.setdefault(store_id, []).append([str(job_id), str(item_id)])
    ordered, lanes, depth = [], [queues[key] for key in sorted(queues, key=str)], 0
    while lanes:
        lanes = [lane for lane in lanes if len(lane) > depth]
        ordered.extend(lane[depth] for lane in lanes)
        depth += 1
    return ordered


def _enqueue_item_chunks(refs: list[list[str]], *, user_id: uuid.UUID | None) -> dict:
    from app.worker import enqueue_update_chunk

    size = max(1, settings.ESL_UPDATE_CHUNK_SIZE)
    chunks = failed = 0
    for start in range(0, len(refs), size):
        try:
            enqueue_update_chunk(refs[start:start + size], str(user_id) if user_id else None)
            chunks += 1
        except Exception:  # noqa: BLE001 — položky zůstávají QUEUED; převezme redispatch sweeper
            failed += 1
            logger.exception("update_chunk_enqueue_failed", extra={"items": len(refs[start:start + size])})
    return {"mode": "async", "items": len(refs), "chunks": chunks, "enqueue_failed_chunks": failed}


PROCESSABLE_ITEM_STATUSES = (JobStatus.QUEUED, JobStatus.PROCESSING, JobStatus.RETRYING)


def lock_item_for_processing(
    db: Session, job_id, item_id, *, statuses: tuple = (JobStatus.QUEUED, JobStatus.RETRYING),
) -> ESLUpdateJobItem | None:
    """
    PERF-2C: zamkne ZAŘÍZENÍ a pak POLOŽKU (jednotné pořadí zámků v aplikaci: device -> item, stejně
    jako stale-retry sweeper) a vrátí položku, jen pokud je stále zpracovatelná (QUEUED/RETRYING).
    Jinak (mezitím dokončená jiným procesem, duplicitní doručení) None a transakce je vrácená.
    """
    locked = lock_item_and_device(db, job_id, item_id, statuses=statuses)
    return locked[0] if locked is not None else None


def lock_item_and_device(
    db: Session, job_id, item_id, *, statuses: tuple = (JobStatus.QUEUED, JobStatus.RETRYING), device_id=None,
) -> tuple[ESLUpdateJobItem, ESLDevice | None] | None:
    """
    Jako `lock_item_for_processing`, ale vrací i ZAŘÍZENÍ — zamčené (`FOR UPDATE`) a čerstvě načtené
    v téže transakci. Volající ho předá `process_job_item(device=...)`, takže příprava zařízení
    nenačítá podruhé (8A-2B-6P).

    `device_id` = zařízení položky, pokud ho volající už zná (položka zařízení nikdy nemění): odpadá
    úvodní dotaz, který ho jinak zjišťuje kvůli pořadí zámků. Stav položky i shoda zařízení se stejně
    ověřují až POD zámkem.
    """
    if device_id is None:
        preview = (
            db.query(ESLUpdateJobItem.esl_device_id, ESLUpdateJobItem.status)
            .filter(ESLUpdateJobItem.id == item_id, ESLUpdateJobItem.job_id == job_id)
            .first()
        )
        if preview is None or preview.status not in statuses:
            db.rollback()
            return None
        device_id = preview.esl_device_id
    device = (
        db.query(ESLDevice).filter(ESLDevice.id == device_id).populate_existing().with_for_update(key_share=True).one_or_none()
    )
    item = (
        db.query(ESLUpdateJobItem)
        .filter(ESLUpdateJobItem.id == item_id, ESLUpdateJobItem.job_id == job_id)
        .populate_existing()
        .with_for_update()
        .first()
    )
    if item is None or item.status not in statuses or item.esl_device_id != device_id:
        db.rollback()
        return None
    return item, device


def _item_devices(db: Session, item_ids: list) -> dict[str, uuid.UUID]:
    """{str(id položky): id zařízení} pro celý chunk jedním dotazem. Neplatné / neznámé ID prostě chybí —
    `lock_item_and_device` si zařízení takové položky dohledá (a odmítne ji) sám."""
    ids = []
    for item_id in item_ids:
        try:
            ids.append(item_id if isinstance(item_id, uuid.UUID) else uuid.UUID(str(item_id)))
        except ValueError:
            continue
    if not ids:
        return {}
    try:
        rows = db.query(ESLUpdateJobItem.id, ESLUpdateJobItem.esl_device_id).filter(ESLUpdateJobItem.id.in_(ids)).all()
    except Exception:  # noqa: BLE001 — je to jen zkratka; bez ní si zařízení dohledá každá položka sama
        db.rollback()
        logger.exception("update_chunk_device_lookup_failed", extra={"items": len(ids)})
        return {}
    return {str(row.id): row.esl_device_id for row in rows}


def process_update_items(db: Session, refs: list, *, user_id: uuid.UUID | None = None) -> dict:
    """
    PERF-2C: zpracuje ohraničený chunk položek (i z více jobů) kanonickým `process_job_item`.
    Každá položka = vlastní transakce; selhání jedné neovlivní ostatní. Po chunku se přepočítá
    stav dotčených jobů (rodičovský job je SUCCESS jen když jsou SUCCESS všechny jeho položky).
    """
    stats = {"items": len(refs), "processed": 0, "skipped": 0, "errors": 0}
    # 8A-SCALE-1F: v režimu async část dávky operace jen PŘIPRAVÍ (odešle je executor, kterému je uvolní dispatcher)
    # a po dobu zpracování drží převzetí svých položek, aby je po pádu procesu znovu rozeslal sweep.
    direct = settings.ESL_UPDATE_DISPATCH != "async"
    claim = None if direct else _ChunkClaim(db, [item_id for _job_id, item_id in refs])
    groups: set = set()
    touched_jobs: list[uuid.UUID] = []
    # 8A-2B-6P: zařízení položek celého chunku JEDNÍM dotazem (místo dotazu na položku) a snímek jobu
    # jednou na job (místo načtení jobu po každém commitu). Stav položky se dál ověřuje až pod zámkem.
    device_by_item = _item_devices(db, [item_id for _job_id, item_id in refs])
    jobs: dict[uuid.UUID, JobRef] = {}
    for job_id, item_id in refs:
        try:
            if claim is not None:
                claim.renew_if_due()
            locked = lock_item_and_device(db, job_id, item_id, device_id=device_by_item.get(str(item_id)))
            if locked is None:
                stats["skipped"] += 1
                continue
            item, device = locked
            if device is not None:
                groups.add(device.provider_connection_id or device.tenant_id)
            ref = jobs.get(item.job_id)
            if ref is None:
                job = db.get(ESLUpdateJob, item.job_id)
                if job.status == JobStatus.QUEUED:
                    job.status = JobStatus.PROCESSING
                ref = jobs[job.id] = JobRef(job.id, job.tenant_id, job.reason)
            item_key = item.id
            process_job_item(db, ref, item, user_id=user_id, device=device, direct=direct)
            item_status, attempts = settled_item_state(db, item)
            _schedule_automatic_retry_if_needed(ref.id, item_key, item_status, attempts, db=db)
            stats["processed"] += 1
            if not direct and stats["processed"] % _REFILL_EVERY_ITEMS == 0:
                _signal_groups(db, groups)   # připravené operace nečekají na konec části dávky
            if ref.id not in touched_jobs:
                touched_jobs.append(ref.id)
        except Exception:  # noqa: BLE001 — jedna položka nesmí shodit zbytek chunku
            db.rollback()
            stats["errors"] += 1
            logger.exception("update_chunk_item_failed", extra={"job_id": str(job_id), "job_item_id": str(item_id)})
    for job_id in touched_jobs:
        try:
            job = db.get(ESLUpdateJob, job_id)
            if job is not None:
                recompute_job_status(db, job)
        except Exception:  # noqa: BLE001
            db.rollback()
            logger.exception("update_chunk_recompute_failed", extra={"job_id": str(job_id)})
    if not direct:
        _signal_groups(db, groups)
    return stats


_REFILL_EVERY_ITEMS = 10


def _signal_groups(db: Session, groups: set) -> None:
    """Signál "doplň" pro skupiny rozpočtu, kterým část dávky právě připravila operace (slučuje se — viz dispatch_signal)."""
    if db.in_transaction():
        db.commit()
    for group_id in groups:
        dispatch_signal.request_refill(group_id)


class _ChunkClaim:
    """
    8A-SCALE-1F (ADR 8A-SCALE-1F/6): PŘEVZETÍ části dávky. Worker si při startu části označí její QUEUED položky
    (`claimed_until` = teď + ESL_UPDATE_CHUNK_LEASE_SECONDS) a během zpracování převzetí obnovuje. Když proces spadne
    (kill -9, OOM), obnovovat přestane a `redispatch_stale_queued_items` položky po vypršení rozešle znovu — do dvou
    minut a z VLASTNÍHO sweepu, ne až po visibility timeoutu brokeru. Zpracování je idempotentní: položku mimo
    QUEUED / RETRYING druhé doručení přeskočí pod zámkem zařízení a položky.
    """
    _STATEMENT = sa_text(
        "UPDATE esl_update_job_items SET claimed_until = now() + make_interval(secs => :lease) "
        "WHERE id = ANY(:ids) AND status = 'QUEUED'"
    ).bindparams(bindparam("ids", type_=ARRAY(PG_UUID(as_uuid=True))))

    def __init__(self, db: Session, item_ids: list):
        self.db, self.ids, self.renewed = db, [], 0.0
        for item_id in item_ids:
            try:
                self.ids.append(item_id if isinstance(item_id, uuid.UUID) else uuid.UUID(str(item_id)))
            except ValueError:
                continue
        self._write()

    def _write(self) -> None:
        self.renewed = time.monotonic()
        if not self.ids:
            return
        try:
            self.db.execute(self._STATEMENT, {"ids": self.ids, "lease": float(settings.ESL_UPDATE_CHUNK_LEASE_SECONDS)})
            self.db.commit()
        except Exception:  # noqa: BLE001 — převzetí je jen pojistka obnovy; bez něj položky rozešle sweep nepřevzatých
            self.db.rollback()
            logger.exception("update_chunk_claim_failed", extra={"items": len(self.ids)})

    def renew_if_due(self) -> None:
        if time.monotonic() - self.renewed >= settings.ESL_UPDATE_CHUNK_RENEW_SECONDS:
            self._write()


def redispatch_stale_queued_items(db: Session, *, now: datetime | None = None) -> dict:
    """
    Recovery ZTRACENÉ části dávky (PERF-2C, 8A-SCALE-1F / ADR 8A-SCALE-1F/6). QUEUED položky se rozešlou znovu, když:

      a) PŘEVZETÍ VYPRŠELO (`claimed_until` < teď): worker část převzal a přestal ji obnovovat — spadl uprostřed
         (kill -9, OOM). Jisté; rozešle se hned. Nejhůř za převzetí (45 s) + periodu sweepu (30 s).
      b) NIKDO JE NEPŘEVZAL a fronta `updates` je prázdná: zpráva se ztratila (výpadek brokeru při rozeslání, ztráta
         dat brokeru). Po ESL_UPDATE_UNCLAIMED_GRACE_SECONDS. Dokud ve frontě něco čeká, položka se za ztracenou
         nepovažuje — čeká na zpracování a druhé rozeslání by frontu jen nafouklo.
      c) délku fronty nelze zjistit (broker nedostupný): původní pravidlo — starší než STALE_QUEUED_GRACE.

    Obnova tedy přichází z VLASTNÍHO sweepu, ne z visibility timeoutu brokeru. Před odesláním se položkám posune
    `updated_at` a zruší převzetí, aby se neposílaly každým sweepem. Duplicitní doručení je bezpečné
    (lock_item_for_processing: položka mimo QUEUED / RETRYING je no-op). Obsluhují částečné indexy.
    """
    now = now or datetime.now(timezone.utc)
    item = ESLUpdateJobItem
    queued = db.query(item.job_id, item.id).filter(item.status == JobStatus.QUEUED)
    lost = (queued.filter(item.claimed_until.isnot(None), item.claimed_until < now)
            .order_by(item.claimed_until).limit(STALE_QUEUED_BATCH).all())
    oldest_claim = db.query(func.min(item.claimed_until)).filter(
        item.status == JobStatus.QUEUED, item.claimed_until.isnot(None), item.claimed_until < now).scalar() if lost else None
    depth = _updates_queue_depth()
    grace = STALE_QUEUED_GRACE if depth is None else timedelta(seconds=settings.ESL_UPDATE_UNCLAIMED_GRACE_SECONDS)
    unclaimed = []
    if depth is None or depth == 0:
        unclaimed = (queued.filter(item.claimed_until.is_(None), item.updated_at < now - grace)
                     .order_by(item.updated_at).limit(STALE_QUEUED_BATCH - len(lost)).all())
    rows = [*lost, *unclaimed]
    if not rows:
        db.rollback()
        return {"items": 0, "errors": 0}
    db.query(item).filter(item.id.in_([item_id for _job_id, item_id in rows]), item.status == JobStatus.QUEUED).update(
        {item.updated_at: func.now(), item.claimed_until: None}, synchronize_session=False)
    db.commit()
    refs = [[str(job_id), str(item_id)] for job_id, item_id in rows]
    waited = round((now - oldest_claim).total_seconds() + settings.ESL_UPDATE_CHUNK_LEASE_SECONDS, 1) if oldest_claim else None
    logger.warning("stale_queued_items_redispatched", extra={
        "items": len(refs), "claim_expired": len(lost), "unclaimed": len(unclaimed), "queue_depth": depth,
        "lost_waited_s": waited})
    if settings.ESL_UPDATE_DISPATCH == "inline":
        stats = process_update_items(db, refs)
        return {"items": len(refs), "errors": stats["errors"], "mode": "inline", "claim_expired": len(lost)}
    enqueued = _enqueue_item_chunks(refs, user_id=None)
    return {**enqueued, "errors": enqueued["enqueue_failed_chunks"], "claim_expired": len(lost), "unclaimed": len(unclaimed),
            "lost_waited_s": waited}


def _updates_queue_depth() -> int | None:
    """Počet zpráv čekajících ve frontě `updates` (části dávek); None = nelze zjistit. V režimu inline fronta není."""
    if settings.ESL_UPDATE_DISPATCH == "inline":
        return None
    try:
        from app.worker import queue_depth, UPDATES_QUEUE
        return queue_depth(UPDATES_QUEUE)
    except Exception:  # noqa: BLE001
        return None


def retry_job_item(db: Session, item: ESLUpdateJobItem, *, user_id: uuid.UUID | None = None) -> ESLUpdateJobItem:
    """
    Manuální retry JEDNÉ položky (spec bod 47, bod 20 kritérium) — explicitní
    operátorský zásah, provedený SYNCHRONNĚ a OKAMŽITĚ (na rozdíl od automatického
    retry, který běží asynchronně přes Celery, viz `app.worker.process_esl_update_job_item`).

    Zpracovává VÝHRADNĚ tento jeden item přes `process_job_item`, NIKDY celý job —
    jinak by u jobu s více zařízeními manuální retry jednoho selhaného zařízení
    omylem znovu zpracoval i ostatní položky téhož jobu, které mezitím buď už
    úspěšně doběhly, nebo čekají na svůj vlastní naplánovaný automatický retry
    (viz analýza rizik, TEST C).

    Řádkový zámek (`with_for_update`) navíc chrání proti kolizi s právě
    probíhajícím automatickým retry téhož itemu (TEST D) — obě cesty (manuální
    i automatická) teď procházejí stejným `process_job_item`, ale mohou být
    spuštěny ze dvou různých DB session/procesů současně (operátor klikne
    "Retry" ve stejnou chvíli, kdy se spustí naplánovaný Celery task). Zámek
    zajistí, že se zpracují postupně, ne souběžně nad stejným řádkem; pokud
    mezitím item už doběhl do SUCCESS, manuální retry je no-op (nic se znovu
    neposílá na už synchronizované zařízení).

    Záměrně NEKONTROLUJE attempts >= max_attempts u FAILED položky — jde o
    explicitní operátorský override, který smí spustit další pokus i po
    vyčerpání automatických retry (varianta A z konzultace, jasně oddělená od
    automatiky: je to jediné místo, kde se retry spouští bez ohledu na
    max_attempts). Pokud i po tomto manuálním pokusu item skončí v RETRYING
    (attempts stále < max_attempts), naplánuje se i běžný navazující automatický
    pokus — manuální zásah tedy automatiku nenahrazuje, jen ji o jeden pokus popožene.
    """
    locked_item = (
        db.query(ESLUpdateJobItem)
        .filter(ESLUpdateJobItem.id == item.id)
        .populate_existing()
        .with_for_update()
        .first()
    )
    if locked_item is None:
        return item
    item = locked_item

    if item.status == JobStatus.SUCCESS:
        # Mezitím (typicky automatickým retry) už úspěšně doběhl — manuální
        # retry je zbytečný a NESMÍ znovu poslat příkaz na už synchronizované zařízení.
        db.rollback()
        return item

    item.status = JobStatus.QUEUED
    db.commit()

    job = db.get(ESLUpdateJob, item.job_id)
    process_job_item(db, job, item, user_id=user_id)
    recompute_job_status(db, job)
    db.refresh(item)

    _schedule_automatic_retry_if_needed(job.id, item.id, item.status, item.attempts, db=db)
    return item


def _recover_one_stale_retrying_item(db: Session, item_id: uuid.UUID, *, now: datetime) -> tuple[str, uuid.UUID | None]:
    """
    Zotaví/finalizuje JEDEN kandidátský item — voláno výhradně z
    `recover_stale_retrying_items` níže. Vrací
    `("recovered" | "superseded" | "failed" | "skipped", job_id)`.

    PROMO-2.1B LOCK ORDERING (bod 4 zadání): `ESLDevice` se zamkne JAKO PRVNÍ
    — STEJNÉ pořadí, jaké už používají `reconcile_device_after_recovery`/
    `reconcile_promotion_prices` (device lock -> re-check -> `has_pending_update_job`
    -> `create_update_job`). Tím jsou sweeper a reconciliation vzájemně
    SERIALIZOVANÉ přes tentýž řádek `esl_devices` — ať zámek získá kterýkoliv
    z nich první, ten druhý po jeho uvolnění (commit) uvidí AKTUÁLNÍ stav:
      - reconciliation vyhraje první -> sweeper níže najde nový pending item
        přes `has_pending_update_job` a starý item BEZPEČNĚ SUPERSEDUJE
        (nereaktivuje ho),
      - sweeper vyhraje první -> item dostane ČERSTVÉ `next_retry_at` PŘED
        tím, než reconciliation (beze změny na její straně) zavolá
        `has_pending_update_job` — ta ho tedy uvidí jako znovu pending a
        NEVYTVOŘÍ druhý job.
    Item se zamyká/znovunačítá AŽ PO získání device zámku, nikdy naopak —
    jediné konzistentní pořadí v aplikaci; reconciliation zámek na item nikdy
    nebere, takže mezi sweeperem a reconciliací nemůže vzniknout deadlock.
    """
    preview = db.get(ESLUpdateJobItem, item_id)
    if preview is None:
        return "skipped", None
    device_id = preview.esl_device_id

    locked_device = (
        db.query(ESLDevice)
        .filter(ESLDevice.id == device_id)
        .populate_existing()
        .with_for_update(key_share=True)
        .first()
    )
    if locked_device is None:
        db.rollback()
        return "skipped", None

    cutoff = now - STALE_RETRY_GRACE
    locked = (
        db.query(ESLUpdateJobItem)
        .filter(ESLUpdateJobItem.id == item_id)
        .populate_existing()
        .with_for_update()
        .first()
    )
    if locked is None:
        db.rollback()
        return "skipped", None

    effective_deadline = locked.next_retry_at or locked.updated_at
    if locked.status != JobStatus.RETRYING or effective_deadline is None or effective_deadline >= cutoff:
        # Mezitím doběhl normální cestou, souběžný sweeper běh ho už zotavil,
        # nebo manuální `retry_job_item` — bezpečný no-op (idempotence,
        # zadání bod 4 "Recovery musí být idempotentní").
        db.rollback()
        return "skipped", None

    job = db.get(ESLUpdateJob, locked.job_id)
    if job is None:
        db.rollback()
        return "skipped", None

    # PROMO-2.1B bod 2: mezitím (PŘED tím, než jsme získali zámek na
    # `ESLDevice`) mohla reconciliation pro STEJNÉ zařízení už vytvořit nový
    # pending job. Díky device zámku výše je tahle kontrola teď spolehlivá —
    # pokud reconciliation nějaký nový pending item vytvořila, musela svou
    # transakci commitnout dřív, než náš zámek prošel. Starý stale item se
    # v tom případě NESMÍ znovu aktivovat (jinak by vznikly dvě "executable"
    # update cesty pro stejné zařízení) — terminálně ho uzavřeme jako
    # CANCELLED (existující, dosud nikde v aplikaci nepoužitá hodnota
    # `JobStatus` — sémanticky přesně "nahrazeno", ne "selhalo"; žádný nový
    # status/typ). `attempts` se NEMĚNÍ — žádná execution neproběhla.
    if has_pending_update_job(db, tenant_id=locked.tenant_id, device_id=device_id, now=now):
        locked.status = JobStatus.CANCELLED
        locked.next_retry_at = None
        locked.last_error = (
            "Naplánovaný retry nahrazen novějším update jobem pro totéž zařízení "
            "(PROMO-2.1B supersede)."
        )
        db.commit()
        recompute_job_status(db, job)
        return "superseded", job.id

    # 8A-2B-6: položka s hardware operací. Fyzická opakování řídí operace — sweeper NIKDY neposílá
    # příkaz sám ani položku nefinalizuje podle svého počtu pokusů. Buď položce dorovná výsledek,
    # který operace mezitím má, nebo operaci jen probudí (task s jejím ID; provede se, je-li splatná).
    if locked.hardware_operation_id is not None:
        operation = (db.query(HardwareOperation).filter(HardwareOperation.id == locked.hardware_operation_id)
                     .populate_existing().first())
        status = OperationStatus(operation.status) if operation is not None else OperationStatus.CANCELLED
        if operation is None or status in (OperationStatus.ACCEPTED, *map(OperationStatus, TERMINAL_STATUSES)):
            project_operation_to_items(
                db, [locked], status, now=now, last_error=operation.failure_message if operation is not None else None,
            )
            db.info.get(_JOBS_TO_SETTLE, set()).discard(job.id)
            db.commit()
            recompute_job_status(db, job)
            return ("failed" if locked.status == JobStatus.FAILED else "recovered"), job.id
        if status is OperationStatus.WAITING_CONNECTIVITY:
            # 8A-2B-8: čekání na konektivitu vlastní dispatcher a circuit breaker — sweeper operaci NEBUDÍ (při výpadku
            # prodejny by to byl task na každou položku), jen položce prodlouží viditelný stav "čeká na konektivitu".
            locked.next_retry_at = now + CONNECTIVITY_ITEM_HOLD
            db.commit()
            return "skipped", None
        locked.next_retry_at = max(operation.next_attempt_at or now, now)
        operation_id = operation.id
        db.commit()
        hw_ops.enqueue_operation(operation_id)
        return "recovered", job.id

    # Normální cesta (zadání bod 1 "Preferovaný flow"): `attempts` se NEMĚNÍ,
    # jen se posune `next_retry_at` a znovu naplánuje STEJNÝ, dosud nikdy
    # neproveden ý pokus.
    if locked.attempts < locked.max_attempts:
        locked.next_retry_at = now + timedelta(seconds=_next_retry_delay_seconds(locked.attempts))
        db.commit()
        from app.worker import schedule_item_retry
        schedule_item_retry(job.id, locked.id, locked.attempts)
        return "recovered", job.id

    # DEFENZIVNÍ větev (mělo by být nedosažitelné za normálního provozu):
    # RETRYING item z `process_job_item` má VŽDY `attempts < max_attempts`
    # — jinak by `_apply_retry_outcome` rovnou nastavilo FAILED. Pojistka
    # pro nekonzistentní data, využívá STÁVAJÍCÍ finalizační mechanismus
    # (write_audit_log + notify_update_failed + recompute_job_status), žádný
    # nový.
    locked.status = JobStatus.FAILED
    locked.next_retry_at = None
    locked.last_error = (
        "Automatický retry se ztratil (Celery/broker) a položka už neměla žádný "
        "zbývající retry budget — obnoveno periodickým sweeperem (PROMO-2.1)."
    )
    locked_device.sync_status = SyncStatus.OUT_OF_SYNC
    locked_device.last_error = locked.last_error
    write_audit_log(
        db, tenant_id=job.tenant_id, action=AuditAction.ESL_UPDATE_FAILED,
        user_id=None, entity_type="ESLDevice", entity_id=str(locked.esl_device_id),
        store_id=locked_device.store_id, source=job.reason, success=False, commit=False,
        system_actor=True,
        details={
            "error": locked.last_error, "stage": "stale_retry_recovery_exhausted",
            "job_id": str(job.id), "job_item_id": str(locked.id), "attempt": locked.attempts,
            "item_status": locked.status.value,
        },
    )
    notify_update_failed(
        db, tenant_id=job.tenant_id, device_id=str(locked_device.id),
        hardware_id=locked_device.hardware_id, error=locked.last_error,
    )
    _signal_retry_exhausted_if_final(db, job, locked, locked_device, stage="stale_retry_recovery_exhausted")
    db.commit()
    recompute_job_status(db, job)
    return "failed", job.id


def recover_stale_retrying_items(db: Session, *, now: datetime | None = None) -> dict:
    """
    PROMO-2.1 sweeper — periodický (Celery beat) úklid RETRYING items, jejichž
    naplánovaná Celery retry zpráva se pravděpodobně ztratila (worker restart/
    crash mezi naplánováním a doručením; Celery/Redis defaultně `task_acks_late
    =False`, takže zpráva je potvrzena hned při přijetí, ne až po doběhnutí —
    viz audit). Bez tohoto by takový item zůstal RETRYING navždy a přes
    `_pending_item_filter`/`has_pending_update_job` by (do vypršení
    STALE_RETRY_GRACE) dál blokoval `reconcile_device_after_recovery`/
    `reconcile_promotion_prices` pro dané zařízení.

    STALE definice (jedna, sdílená s `_pending_item_filter`): status RETRYING
    A `COALESCE(next_retry_at, updated_at) < now - STALE_RETRY_GRACE`. Řádky
    z doby PŘED touto migrací (next_retry_at IS NULL) se posuzují podle
    `updated_at` — bezpečná zpětně kompatibilní interpretace bez nutnosti
    backfillu (zadání bod 7).

    Idempotence: FÁZE 1 (bez zámku) jen VYBERE kandidáty; FÁZE 2
    (`_recover_one_stale_retrying_item`) je zpracuje JEDEN PO DRUHÉM, každý
    pod vlastním řádkovým zámkem s opětovným ověřením staleness — souběžný/
    opakovaný běh sweeperu nad stejným itemem je tedy bezpečný no-op pro
    všechny běhy kromě prvního, který ho reálně zotaví/finalizuje. Recovery
    posune `next_retry_at` dopředu (na nový, blízký naplánovaný čas), takže
    stejný item nebude znovu vybrán jako kandidát dřív, než uplyne CELÝ nový
    `STALE_RETRY_GRACE` — žádné duplicitní enqueue v rychlém sledu.

    Jeden item = jedna nezávislá transakce/zámek, takže zotavení jednoho
    zařízení/tenantu nijak neovlivní zpracování ostatních kandidátů ve stejném
    běhu (zadání bod "recovery jednoho tenant/device neovlivní jiné").
    """
    now = now or datetime.now(timezone.utc)
    cutoff = now - STALE_RETRY_GRACE
    effective_deadline = func.coalesce(ESLUpdateJobItem.next_retry_at, ESLUpdateJobItem.updated_at)

    candidate_ids = [
        row.id for row in
        db.query(ESLUpdateJobItem.id)
        .filter(ESLUpdateJobItem.status == JobStatus.RETRYING, effective_deadline < cutoff)
        # 8A-SCALE-1G: ohraničená dávka přes částečný index ix_esl_update_job_items_retrying_due (zbytek příští běh)
        .order_by(effective_deadline)
        .limit(STALE_RETRY_BATCH)
        .all()
    ]

    result = {
        "items_checked": len(candidate_ids), "items_recovered": 0, "items_finalized_failed": 0,
        "items_superseded": 0, "jobs_finalized": 0, "errors": 0,
    }
    finalized_job_ids: set[uuid.UUID] = set()
    for item_id in candidate_ids:
        try:
            outcome, job_id = _recover_one_stale_retrying_item(db, item_id, now=now)
        except Exception:  # noqa: BLE001 — jeden problematický item nesmí zastavit zbytek sweepu
            logger.exception("stale_retry_sweeper_item_failed", extra={"job_item_id": str(item_id)})
            db.rollback()
            result["errors"] += 1
            continue
        if outcome == "recovered":
            result["items_recovered"] += 1
        elif outcome == "failed" and job_id is not None:
            result["items_finalized_failed"] += 1
            finalized_job_ids.add(job_id)
        elif outcome == "superseded" and job_id is not None:
            result["items_superseded"] += 1
            finalized_job_ids.add(job_id)

    result["jobs_finalized"] = len(finalized_job_ids)
    return result
