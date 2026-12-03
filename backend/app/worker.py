"""
Celery worker (spec bod 26, 19). V MVP je zpracování jobů voláno i synchronně
z API vrstvy (viz esl_update_service.process_update_job), ale produkční
nasazení má aktualizace routovat přes tento worker, aby neblokovaly request cyklus.
"""
import logging
import os
from datetime import datetime, timezone

from celery import Celery
from celery.schedules import crontab
from celery.signals import worker_process_init, worker_ready

from app.core.celery_observability import install_celery_observability
from app.core.config import settings
from app.core.task_lock import singleton
from app.core import sql_gap_trace
from app.db.session import SessionLocal, engine as _engine
from app.hardware.compat import prefetch_provider_connections
from app.hardware.device_lifecycle import DeviceLifecycle
from app.hardware.contracts import OutcomeClass
from app.hardware.operations import RETRY_BASE_SECONDS, ROUTE_SCOPES, connectivity_scope_of, retry_backoff_seconds
from app.models.esl import ESLUpdateJob, ESLUpdateJobItem, ESLDevice, ESLStatus, JobStatus, SyncStatus
from app.models.product import Product, ProductPrice
from app.models.tenant import Tenant
from app.services.esl_update_service import (
    process_update_job, process_job_item, recompute_job_status, confirm_device_state,
    reconcile_device_after_recovery, reconcile_battery_state, reconcile_offline_state,
    reconcile_promotion_prices, recover_stale_retrying_items, reconcile_campaign_render_state,
    dispatch_update_jobs, lock_item_for_processing, process_update_items, redispatch_stale_queued_items,
    begin_device_observation, dispatch_hardware_operations, run_operation_and_settle, settle_job_statuses,
    _schedule_automatic_retry_if_needed,
)
from app.services import gateway_health_service as gateway_health
from app.services import store_mode_lookup
from app.services import device_lifecycle_service  # noqa: F401 — registruje PROVISION / DEPROVISION handlery
from app.services.audit_service import write_audit_log
from app.services.notification_service import notify_gateway_offline, notify_device_recovered
# 8A-SCALE-1F: notifikační vrstvu si služby importují líně (cyklus importů). První selhání operace v procesu ji tak
# načítalo UVNITŘ transakce pod zámkem zařízení (~1 s nečinné transakce na proces) — worker ji načte při startu.
from app.services import notifications as _notifications  # noqa: F401
from app.models.audit import AuditAction

# Krátký, lineárně rostoucí backoff pro automatický retry jednotlivé položky
# update jobu (5 s, 10 s, 15 s, ...). Dost krátké pro interaktivní testování a
# demo prostředí tohoto projektu, ale zároveň žádná okamžitá nekonečná
# rekurze — mezi pokusy vždy uplyne reálný čas přes Celery countdown/broker.
RETRY_BASE_COUNTDOWN_SECONDS = RETRY_BASE_SECONDS

celery_app = Celery("esl_management", broker=settings.CELERY_BROKER_URL, backend=settings.CELERY_RESULT_BACKEND)

# PERF-2A: izolace front. Dlouhý poll_device_states běží ve VLASTNÍ frontě (dedikovaný polling
# worker v produkci), aby nikdy neobsadil sloty workeru, který obsluhuje minutové tasky
# (reconciliace, stale-retry sweeper, notifikace) a update joby/retry. Vše ostatní = výchozí fronta.
DEFAULT_QUEUE = "celery"
POLL_QUEUE = "polling"
# PERF-2C: zpracování ESL update položek (hromadné chunky, celé joby, automatické retry) má vlastní
# frontu + dedikovaný worker — velký campaign/ERP fan-out neobsadí sloty minutových tasků ani pollu.
UPDATES_QUEUE = "updates"
# 8A-SCALE-1F (ADR 8A-SCALE-1F/1, /2): DISPATCHER má vlastní frontu a vlastní worker (concurrency 1–2) — tick, doplnění
# slotů, zdraví bran a sweepy nikdy nečekají za dávkami, renderem ani za odesíláním. ODESÍLÁNÍ (fyzický krok jedné
# operace) má také vlastní frontu: `hardware` obsluhuje worker s poolem vláken (úloha většinu času čeká na bránu),
# `hardware_serial` procesy pro adaptéry, které nedeklarují thread-safety. Fronta `updates` nese jen části dávek
# (příprava a render) a retry položek.
DISPATCH_QUEUE = "dispatch"
HARDWARE_QUEUE = "hardware"
HARDWARE_SERIAL_QUEUE = "hardware_serial"
POLL_MESSAGE_EXPIRES_SECONDS = 270
celery_app.conf.task_default_queue = DEFAULT_QUEUE
celery_app.conf.task_routes = {
    "app.worker.poll_device_states": {"queue": POLL_QUEUE},
    "app.worker.process_esl_update_items": {"queue": UPDATES_QUEUE},
    "app.worker.process_esl_update_job": {"queue": UPDATES_QUEUE},
    "app.worker.process_esl_update_job_item": {"queue": UPDATES_QUEUE},
    # 8A-2B-6: fyzické provedení jedné hardware operace (zpráva nese jen její ID). Fronta podle adaptéru: viz
    # enqueue_hardware_operation (výchozí `hardware`).
    "app.worker.execute_hardware_operation": {"queue": HARDWARE_QUEUE},
    "app.worker.dispatch_hardware_operations": {"queue": DISPATCH_QUEUE},
    "app.worker.refill_dispatch": {"queue": DISPATCH_QUEUE},
    "app.worker.evaluate_gateway_health": {"queue": DISPATCH_QUEUE},
    "app.worker.redispatch_stale_queued_items": {"queue": DISPATCH_QUEUE},
    "app.worker.recover_stale_retrying_items": {"queue": DISPATCH_QUEUE},
}
# Periodické úlohy, které MUSÍ jet ve frontě dispatcheru (test směrování hlídá, aby se regrese nevrátila potichu).
DISPATCH_QUEUE_TASKS = frozenset({
    "app.worker.dispatch_hardware_operations", "app.worker.evaluate_gateway_health",
    "app.worker.redispatch_stale_queued_items", "app.worker.recover_stale_retrying_items",
})

# PERF-2A: overlap lock pollu (app/core/task_lock.py). TTL se prodlužuje po každé dávce zařízení;
# spadlý/zaseknutý worker ho přestane prodlužovat a lock nejpozději po TTL vyprší (< beat interval).
POLL_LOCK_NAME = "poll_device_states"
POLL_LOCK_TTL_SECONDS = 180
POLL_BATCH_SIZE = 200
POLL_DEVICE_INCIDENT_TYPES = ("ESL_OFFLINE", "LOW_BATTERY", "PRICE_MISMATCH", "UPDATE_FAILED")
ACTIVATE_PRICES_BATCH = 200   # 8A-SCALE-1G: splatných plánovaných cen na běh (zbytek vezme další minuta)


def build_beat_schedule(environment: str, fast: bool) -> dict:
    """
    Beat schedule. Produkce/development: přesně původní intervaly.

    E2E-2: `E2E_FAST_SCHEDULE=true` zkrátí intervaly VÝHRADNĚ při ENVIRONMENT=e2e (jinak se
    flag ignoruje; production guard ho v production navíc odmítne) — E2E testy pak čekají na
    konkrétní stav (expect.poll) místo minut. Názvy entries zůstávají (identifikátory pro
    ops/periodic_task_runs); fingerprint odpovídá skutečnému runtime schedule, protože API
    i beat v E2E stacku počítají schedule ze stejného env.
    """
    e2e_fast = fast and environment.strip().lower() == "e2e"
    minute = 10.0 if e2e_fast else crontab(minute="*")
    return {
        "activate-scheduled-prices-every-minute": {
            "task": "app.worker.activate_scheduled_prices",
            "schedule": minute,
        },
        "poll-device-states-every-5-minutes": {
            "task": "app.worker.poll_device_states",
            "schedule": 15.0 if e2e_fast else crontab(minute="*/5"),
            # PERF-2A: zpráva, kterou polling worker nestihl vyzvednout (výpadek workeru), se po
            # 270 s zahodí — po obnovení workeru nepoběží dávka zastaralých pollů za sebou.
            "options": {"expires": POLL_MESSAGE_EXPIRES_SECONDS},
        },
        "reconcile-promotion-prices-every-minute": {
            "task": "app.worker.reconcile_promotion_prices",
            "schedule": minute,
        },
        "recover-stale-retrying-items-every-minute": {
            "task": "app.worker.recover_stale_retrying_items",
            "schedule": 30.0 if e2e_fast else crontab(minute="*"),
        },
        "reconcile-campaign-render-state-every-minute": {
            "task": "app.worker.reconcile_campaign_render_state",
            "schedule": minute,
        },
        # NOTIFY-2: e-mail outbox dispatcher (DB outbox = zdroj pravdy, viz notification_dispatcher).
        "dispatch-notifications-every-30-seconds": {
            "task": "app.worker.dispatch_notifications",
            "schedule": 30.0,
        },
        # PERF-2C: QUEUED update položky bez zpracování > 10 min (ztracená chunk zpráva) -> znovu dispatch.
        # 8A-SCALE-1F: po ESL_UPDATE_SWEEP_SECONDS (30 s) — ztracená část dávky se musí obnovit do 2 minut
        # (vypršelé převzetí 45 s + perioda sweepu). Název položky zůstává (identifikátor v periodic_task_runs).
        "redispatch-stale-queued-items-every-minute": {
            "task": "app.worker.redispatch_stale_queued_items",
            "schedule": float(settings.ESL_UPDATE_SWEEP_SECONDS),
            "options": {"expires": max(10.0, 2 * float(settings.ESL_UPDATE_SWEEP_SECONDS))},
        },
        # 8A-2B-7: tick dispatcheru hardware operací — uvolňuje čekající operace k executoru v mezích
        # rozpočtů (globální / connection / prodejna / gateway / zařízení), férově mezi prodejnami a podle
        # priority; řídí circuit breaker a recovery (propadlý lease, ztracená zpráva, splatný retry /
        # ověření). Nahrazuje minutovou recovery z 8A-2B-6. Souběžné ticky se nehromadí (advisory zámek).
        "dispatch-hardware-operations": {
            "task": "app.worker.dispatch_hardware_operations",
            "schedule": 2.0 if e2e_fast else float(settings.HW_DISPATCH_TICK_SECONDS),
            # Zpráva, kterou worker nestihl vyzvednout do dalšího ticku, je k ničemu — další tick udělá totéž.
            "options": {"expires": max(10.0, 4 * float(settings.HW_DISPATCH_TICK_SECONDS))},
        },
        # 8A-2B-8: dávkové vyhodnocení gateway health (probe, přechody, kroky reconnectu, incidenty). Počet dotazů
        # nezávisí na počtu gateway; dispatcher tick se o health nestará (čte jen circuity).
        "evaluate-gateway-health": {
            "task": "app.worker.evaluate_gateway_health",
            "schedule": 5.0 if e2e_fast else float(settings.HW_HEALTH_EVALUATE_SECONDS),
            "options": {"expires": max(10.0, 2 * float(settings.HW_HEALTH_EVALUATE_SECONDS))},
        },
        # 8A-2B-9: přepočet store_operational_summary (dashboard a seznam prodejen čtou jen souhrn). Vlastní task:
        # jeden dávkový průchod pro všechny prodejny, na operace ani circuity nesahá a dispatcher tick na něj nečeká.
        "recompute-store-summaries": {
            "task": "app.worker.recompute_store_summaries",
            "schedule": 5.0 if e2e_fast else float(settings.STORE_SUMMARY_INTERVAL_SECONDS),
            # Nevyzvednutá zpráva je po dalším intervalu k ničemu — další přepočet spočítá totéž čerstvěji.
            "options": {"expires": max(10.0, 2 * float(settings.STORE_SUMMARY_INTERVAL_SECONDS))},
        },
        # SEC-PROD-4: retence refresh sessions (revokované/expirované starší než retention -> smazat v dávkách).
        "cleanup-refresh-sessions-hourly": {
            "task": "app.worker.cleanup_refresh_sessions",
            "schedule": crontab(minute="17"),
        },
        # 8A-2B-10: GC nereferencovaných artefaktů renderu (rendered_artifacts) starších než grace. Bounded
        # dávky; na operace ani zařízení nezapisuje.
        "gc-rendered-artifacts-hourly": {
            "task": "app.worker.gc_rendered_artifacts",
            "schedule": crontab(minute="41"),
        },
        # 8A-2B-11: porovnání cen s pokladnou (cenová parita + regál ↔ pokladna) pro každý tenant se zdrojem cen
        # pokladny. Množinové: pevný počet příkazů na tenant; souběžný běh téhož tenantu se přeskočí.
        "compare-pos-prices": {
            "task": "app.worker.compare_pos_prices",
            "schedule": 10.0 if e2e_fast else float(settings.POS_COMPARE_INTERVAL_SECONDS),
            "options": {"expires": max(10.0, float(settings.POS_COMPARE_INTERVAL_SECONDS))},
        },
        # 8A-2B-11B: záznam historie prodejní ceny (podklad „nejnižší ceny za 30 dní“ a cenová evidence). Množinové:
        # pevný počet příkazů na tenant; souběžný průchod téhož tenantu se přeskočí.
        "observe-selling-prices": {
            "task": "app.worker.observe_selling_prices",
            "schedule": 10.0 if e2e_fast else float(settings.PRICE_HISTORY_INTERVAL_SECONDS),
            "options": {"expires": max(10.0, float(settings.PRICE_HISTORY_INTERVAL_SECONDS))},
        },
        # 8A-2B-11: sweep inboxu callbacků — události, které worker nezpracoval (ztracená zpráva, výpadek brokeru).
        "sweep-callback-inbox": {
            "task": "app.worker.sweep_callback_inbox",
            "schedule": 5.0 if e2e_fast else float(settings.INBOX_SWEEP_INTERVAL_SECONDS),
            "options": {"expires": max(10.0, 2 * float(settings.INBOX_SWEEP_INTERVAL_SECONDS))},
        },
        # 8A-2B-11: retence — cenová historie (3 roky), běhy a rozdíly porovnání (90 dní), zpracovaný inbox.
        "apply-price-data-retention-daily": {
            "task": "app.worker.apply_price_data_retention",
            "schedule": crontab(hour="3", minute="23"),
        },
        # 8A-2B-12B: retence osobních údajů (IP v auditu, notifikace, neaktivní účty, nedokončený zápis MFA). Bez
        # RETENTION_ENABLED jen spočítá, co by udělala (dry-run) — nic nemění.
        "apply-privacy-retention-daily": {
            "task": "app.worker.apply_privacy_retention",
            "schedule": crontab(hour="3", minute="47"),
        },
        # 8A-SCALE-1G: retence provozních dat (operace, joby, rendery, vyřešené události, historie zdraví brány) — mimo
        # špičku, po částech; bez RETENTION_ENABLED jen dry-run. Zákonná cenová evidence a audit se nemažou nikdy.
        "apply-operational-retention-daily": {
            "task": "app.worker.apply_operational_retention",
            "schedule": crontab(hour="3", minute="35"),
        },
    }


celery_app.conf.beat_schedule = build_beat_schedule(settings.ENVIRONMENT, settings.E2E_FAST_SCHEDULE)
# OPS-2: JSON logging, request_id propagace, periodic_task_runs evidence a Beat
# heartbeat/fingerprint (viz app/core/celery_observability.py). Nemění task
# business logiku ani retry/backoff/acks sémantiku.
install_celery_observability(celery_app)

logger = logging.getLogger(__name__)

# DEPLOY-2: worker i beat (i API, které tento modul importuje) v production
# odmítnou start při nebezpečné konfiguraci nebo schématu neodpovídajícím kódu
# — stará verze workeru/beatu tak nemůže tiše běžet proti novějšímu schématu.
sql_gap_trace.install(_engine)   # 8A-SCALE-1F: jen s ESL_SQL_GAP_TRACE_MS (diagnostika nečinných transakcí)

from app.core.production_guard import enforce_production_guard  # noqa: E402

enforce_production_guard(check_schema=True)


@worker_ready.connect
def _memdiag_start(**_kwargs):
    """Paměťová diagnostika workeru (soak po ADR 8A-SCALE-2F/16) jen s ESL_MEMDIAG=1; výchozí stav vypnuto — modul
    se ani nenačte. Viz app/core/memdiag.py."""
    if os.environ.get("ESL_MEMDIAG") == "1":
        from app.core import memdiag

        memdiag.start()


@worker_process_init.connect
def _reset_db_pool_after_fork(**_kwargs):
    """
    SEC-PROD-4: guard výše se v production připojuje k DB už v PARENT procesu workeru a spojení
    zůstane v poolu. Prefork child procesy by ho zdědily a sdílely jeden socket (psycopg2
    "error with status PGRES_TUPLES_OK and no message from the libpq"). Každý child proto
    zahodí zděděný pool bez zavření parent spojení (doporučený SQLAlchemy postup pro fork).
    """
    from app.db.session import engine

    engine.dispose(close=False)


@celery_app.task(name="app.worker.process_esl_update_job")
def process_esl_update_job_task(job_id: str):
    db = SessionLocal()
    try:
        job = db.get(ESLUpdateJob, job_id)
        if job:
            process_update_job(db, job)
    finally:
        db.close()


def _compute_retry_countdown(attempts: int) -> int:
    """Lineární backoff podle počtu už provedených pokusů (5 s, 10 s, 15 s, ...). Od 8A-2B-6 je vzorec
    v app/hardware/operations.py — stejný pro retry položky i `next_attempt_at` hardware operace."""
    return retry_backoff_seconds(attempts)


def schedule_item_retry(job_id, item_id, attempts: int) -> None:
    """
    Naplánuje `process_esl_update_job_item_task` na později (Celery countdown,
    ne okamžité volání) pro DANÝ (job_id, item_id) pár. Jediné místo v aplikaci,
    které volá `.apply_async()` pro automatický retry — voláno jak ze
    synchronního `process_update_job` (přes esl_update_service._schedule_automatic_retry_if_needed),
    tak z tohoto souboru, když sama sebe znovu naplánuje položková úloha níže.
    """
    process_esl_update_job_item_task.apply_async(
        args=[str(job_id), str(item_id)],
        countdown=_compute_retry_countdown(attempts),
    )


@celery_app.task(name="app.worker.process_esl_update_job_item")
def process_esl_update_job_item_task(job_id: str, item_id: str):
    """
    Automatický retry JEDNÉ položky update jobu (architektonická mezera z
    analýzy: dřív žádný Celery task takto naplánován nebyl, retry byl jen
    ruční přes /retry). Zpracovává VÝHRADNĚ item_id — nikdy celý job, takže
    ostatní položky stejného jobu (např. už úspěšná zařízení, nebo jiné
    zařízení čekající na VLASTNÍ naplánovaný retry) zůstávají nedotčené.

    Ochrana proti duplicitnímu/souběžnému doručení stejného tasku (TEST D):
    `SELECT ... FOR UPDATE` zamkne řádek položky na dobu transakce. Pokud
    dorazí dvě kopie stejného tasku (Celery redelivery) skutečně souběžně,
    druhá transakce počká, až první commitne, pak uvidí AKTUÁLNÍ (už ne
    QUEUED/RETRYING) stav a nic dalšího neudělá — nedojde tedy k dvojímu
    odeslání update příkazu ani k překročení max_attempts. Sekvenční (ne
    souběžné) duplicitní doručení je pokryto stejnou kontrolou stavu.

    Nejde o self.retry() kolem celé funkce (to by mohlo znovu zpracovat i
    už úspěšné položky jobu) — každé volání je samostatná úloha vázaná na
    jeden konkrétní item, a další pokus se plánuje explicitně přes
    `schedule_item_retry`, jen když item skončí v RETRYING.
    """
    db = SessionLocal()
    try:
        # PERF-2C: zámek zařízení PŘED zámkem položky (jednotné pořadí device -> item se sweeperem
        # a process_job_item) — viz esl_update_service.lock_item_for_processing.
        item = lock_item_for_processing(db, job_id, item_id)
        if item is None:
            # Item už mezitím dořešil jiný proces (manuální /retry, nebo
            # duplicitní doručení stejného tasku) — bezpečný no-op.
            return

        job = db.get(ESLUpdateJob, job_id)
        if job is None:
            db.rollback()
            return

        process_job_item(db, job, item)
        recompute_job_status(db, job)

        # Položka zůstala RETRYING — naplánuj další pokus. 8A-2B-6: u položky s hardware operací je
        # to jen probuzení téže operace; čeká-li operace na vlastní termín, budí se sama.
        _schedule_automatic_retry_if_needed(job.id, item.id, item.status, item.attempts, db=db)
    finally:
        db.close()


# ignore_result: výsledek nikdo nečte (stav je v PostgreSQL) — a zveřejnění ani dokončení úlohy tak při výpadku
# Redis nečeká na result backend (8A-2B-8 drill v2: ~105 s na jednu zprávu).
# acks_late (8A-SCALE-1G, ADR 8A-SCALE-1G/9): zpráva se potvrdí až po provedení, takže prefetch počítá i běžící úlohy
# a worker nikdy nedrží zprávu čekající na volné vlákno. Takovou zprávu Celery při ztrátě spojení s brokerem zahodí
# (Consumer.on_close) a v Redisu by čekala na visibility timeout — operace by se obnovila až propadnutím lease.
# Nepotvrzená zpráva zabitého workeru se po visibility timeoutu doručí znovu a se starým tokenem nic neudělá.
@celery_app.task(name="app.worker.execute_hardware_operation", ignore_result=True, acks_late=True)
def execute_hardware_operation_task(operation_id: str, dispatch_token: str | None = None):
    """
    8A-2B-6: fyzické provedení JEDNÉ hardware operace. Zpráva nese jen ID — stav, cíl, payload i trasu
    si executor načte z PostgreSQL (žádné bajty renderu ani přihlašovací údaje v Redis). Duplicitní
    nebo předčasné doručení je bezpečné: o kroku rozhoduje lease pod zámkem řádku operace a termín
    `next_attempt_at`.

    8A-2B-7: `dispatch_token` = token lease, kterým operaci uvolnil dispatcher. Jen s ním executor
    převezme operaci, kterou dispatcher drží; zpráva se starším tokenem (operace mezitím uvolněna
    znovu) nebo duplicitní doručení nic neudělá. Bez tokenu jde o přímé provedení přes vstupní kontrolu.
    """
    import uuid as uuid_lib

    from app.hardware.compat import narrow_topology_to_device

    db = SessionLocal()
    narrow_topology_to_device(db)   # 8A-SCALE-1F: jedna operace = jen její connection a gateway, ne topologie tenantu
    try:
        run = run_operation_and_settle(
            db, uuid_lib.UUID(operation_id), dispatch_token=uuid_lib.UUID(dispatch_token) if dispatch_token else None,
        )
        return {"operation_id": operation_id, "status": run.status, "steps": run.steps}
    finally:
        db.close()


# Zveřejnění hardware operace je ohraničené: nedostupný broker se pozná rychle a operace zůstává v PostgreSQL
# (lease se vrátí, další tick ji zveřejní znovu) — dlouhé opakování by blokovalo tick i HTTP požadavek.
_PUBLISH_RETRY = {"max_retries": 1, "interval_start": 0, "interval_step": 0.2, "interval_max": 0.2}


def hardware_queue_for(adapter_key: str | None) -> str:
    """8A-SCALE-1F: fronta executoru podle adaptéru. Adaptér, který deklaruje thread-safety (`thread_safe`
    v ProviderCapabilities), obsluhuje worker s poolem vláken (`hardware`); ostatní — i neznámý adaptér a zařízení
    bez connection — dostanou vlastní procesy (`hardware_serial`)."""
    if adapter_key:
        try:
            from app.hardware.registry import get_adapter_v2
            if get_adapter_v2(adapter_key).describe().capabilities.thread_safe:
                return HARDWARE_QUEUE
        except Exception:  # noqa: BLE001 — neznámý adaptér: executor operaci uzavře jako PROVIDER_CONFIG_INVALID
            pass
    return HARDWARE_SERIAL_QUEUE


def enqueue_hardware_operation(operation_id: str, countdown: float | None = None, dispatch_token: str | None = None,
                               adapter_key: str | None = None) -> None:
    """Jediné místo, které posílá hardware operaci do Celery (fronta `hardware` / `hardware_serial` podle adaptéru)."""
    args = [operation_id, dispatch_token] if dispatch_token else [operation_id]
    execute_hardware_operation_task.apply_async(args=args, countdown=countdown, retry=True, retry_policy=_PUBLISH_RETRY,
                                                queue=hardware_queue_for(adapter_key))


# ignore_result: stav je v PostgreSQL. Zpráva, kterou worker nestihl vyzvednout, je po chvíli k ničemu (tick).
@celery_app.task(name="app.worker.refill_dispatch", ignore_result=True)
def refill_dispatch_task(group_id: str):
    """8A-SCALE-1F: doplnění volných slotů JEDNÉ skupiny rozpočtu (provider connection) hned po uvolnění — viz
    app/services/dispatch_signal.py a hardware_dispatcher.refill. Stateless; ztracená zpráva nic neztratí (tick)."""
    import uuid as uuid_lib

    from app.services.esl_update_service import refill_hardware_operations

    db = SessionLocal()
    try:
        return refill_hardware_operations(db, uuid_lib.UUID(group_id)).as_dict()
    finally:
        db.close()


def enqueue_refill(group_id: str) -> None:
    """Jediné místo, které posílá doplnění do Celery (fronta `dispatch`). Bez opakování: signál je jen urychlení."""
    refill_dispatch_task.apply_async(args=[group_id], retry=False, expires=10)


def queue_depth(name: str) -> int | None:
    """Počet zpráv čekajících ve frontě brokeru (Redis LLEN); None = nelze zjistit. Jen čte."""
    try:
        with celery_app.connection_for_read() as connection:
            return int(connection.default_channel.client.llen(name))
    except Exception:  # noqa: BLE001
        return None


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.dispatch_hardware_operations", ignore_result=True)
# 8A-SCALE-1G: nejvýš jeden tick najednou (ADR 8A-SCALE-1G/10) — ticky nahromaděné za výpadku brokeru se po obnově
# doručí naráz; advisory zámek sweepu chrání jen sweep, výběr by běžel dvakrát vedle sebe.
@singleton("dispatch_hardware_operations", ttl_seconds=30)
def dispatch_hardware_operations_task():
    """8A-2B-7: jeden ohraničený tick dispatcheru (viz app/services/hardware_dispatcher.py). Stateless —
    vynechaná iterace beatu nic neztratí, operace i stav circuitů zůstávají v PostgreSQL. Vrací
    počítadla (errors > 0 -> ops warning přes periodic_task_runs)."""
    db = SessionLocal()
    try:
        return dispatch_hardware_operations(db).as_dict()
    finally:
        db.close()


@celery_app.task(name="app.worker.process_esl_update_items")
def process_esl_update_items_task(refs: list, user_id: str | None = None):
    """
    PERF-2C: jeden ohraničený chunk [(job_id, item_id), ...] z `dispatch_update_jobs` (fronta
    `updates`). Každá položka jde kanonickým `process_job_item` pod zámkem zařízení; položka mimo
    QUEUED/RETRYING (redelivery, dvojí dispatch, mezitím zpracovaná) je no-op.
    """
    import uuid as uuid_lib

    db = SessionLocal()
    try:
        return process_update_items(db, refs, user_id=uuid_lib.UUID(user_id) if user_id else None)
    finally:
        db.close()


def enqueue_update_chunk(refs: list, user_id: str | None) -> None:
    """Jediné místo, které posílá chunk update položek do Celery (routing -> fronta `updates`)."""
    process_esl_update_items_task.apply_async(args=[refs, user_id])


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.redispatch_stale_queued_items", ignore_result=True)
@singleton("redispatch_stale_queued_items", ttl_seconds=120)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def redispatch_stale_queued_items_task():
    """PERF-2C recovery: QUEUED položky bez zpracování déle než 10 min -> znovu dispatch (viz service)."""
    db = SessionLocal()
    try:
        return redispatch_stale_queued_items(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.activate_scheduled_prices", ignore_result=True)
@singleton("activate_scheduled_prices", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def activate_scheduled_prices():
    """
    Aktivuje naplánované cenové změny, jejichž effective_from už nastal (spec bod 19).
    1) aktivuje novou cenu, 2) vyrenderuje/pošle update na přiřazená ESL, 3) audit log.
    """
    db = SessionLocal()
    result = {"activated": 0, "skipped_locked": 0, "jobs": 0}
    try:
        now = datetime.now(timezone.utc)
        # 8A-SCALE-1G: dávka splatných změn přes částečný index (jen neaplikované), každá změna = vlastní krátká
        # transakce se zámkem řádku (SKIP LOCKED: souběžný běh / ruční aktivace téže změny ji neaplikuje dvakrát).
        pending_ids = [row[0] for row in db.query(ProductPrice.id).filter(
            ProductPrice.is_applied == False, ProductPrice.effective_from <= now,  # noqa: E712
        ).order_by(ProductPrice.effective_from).limit(ACTIVATE_PRICES_BATCH)]
        db.rollback()
        for price_change_id in pending_ids:
            price_change = (db.query(ProductPrice).filter(ProductPrice.id == price_change_id,
                                                          ProductPrice.is_applied == False)  # noqa: E712
                            .with_for_update(skip_locked=True).first())
            if price_change is None:
                db.rollback()
                result["skipped_locked"] += 1
                continue
            product = db.get(Product, price_change.product_id)
            if not product:
                db.rollback()
                continue
            result["activated"] += 1
            old_price = float(product.base_price)
            product.base_price = price_change.new_price
            price_change.is_applied = True
            db.commit()

            write_audit_log(
                db, tenant_id=price_change.tenant_id, action=AuditAction.PRICE_CHANGED,
                entity_type="Product", entity_id=str(product.id), source="SYSTEM", system_actor=True,
                old_value={"price": old_price}, new_value={"price": float(price_change.new_price)},
                details={"scheduled": True, "product_price_id": str(price_change.id)},
            )

            from app.models.esl import ESLDevice
            from app.services.esl_update_service import create_update_job
            device_ids = [
                d.id for d in db.query(ESLDevice).filter(
                    ESLDevice.tenant_id == price_change.tenant_id, ESLDevice.assigned_product_id == product.id
                ).all()
            ]
            if device_ids:
                job = create_update_job(
                    db, tenant_id=price_change.tenant_id, device_ids=device_ids,
                    requested_by=None, reason="SCHEDULED_PRICE_CHANGE",
                )
                # PERF-2C: zpracování přes hromadný dispatch (v produkci async fronta `updates`).
                dispatch_update_jobs(db, [job.id])
                result["jobs"] += 1
        return result
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.reconcile_promotion_prices", ignore_result=True)
@singleton("reconcile_promotion_prices", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def reconcile_promotion_prices_task():
    """
    PROMO-2: promotion lifecycle. Každou minutu porovná cílovou cenu (podle
    `get_active_promotion`) s `device.desired_price` a při rozdílu založí a zpracuje
    standardní update job — viz `esl_update_service.reconcile_promotion_prices`.
    Stateless, takže vynechaná iterace beatu nic neztratí.
    """
    # 8A-SCALE-1G: kandidáti řízení změnami + rolující průchod, po částech (app/services/incremental_jobs.py).
    from app.services import incremental_jobs

    db = SessionLocal()
    try:
        return incremental_jobs.run_promotion_reconcile(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.recover_stale_retrying_items", ignore_result=True)
@singleton("recover_stale_retrying_items", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def recover_stale_retrying_items_task():
    """
    PROMO-2.1: periodický sweeper pro RETRYING items, jejichž naplánovaná
    Celery retry zpráva se pravděpodobně ztratila (worker restart/crash mezi
    `schedule_item_retry`'s `apply_async(countdown=...)` a skutečným
    doručením — viz `esl_update_service.recover_stale_retrying_items`
    docstring pro plný root-cause audit). Bez tohoto by takový item zůstal
    RETRYING navždy a blokoval by další automatické update/reconciliation
    operace pro dané zařízení. Stateless (stejně jako
    `reconcile_promotion_prices_task` výše) — vynechaná iterace beatu nic
    neztratí, jen se stale item zotaví/finalizuje o minutu později.
    """
    db = SessionLocal()
    try:
        return recover_stale_retrying_items(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.reconcile_campaign_render_state", ignore_result=True)
@singleton("reconcile_campaign_render_state", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def reconcile_campaign_render_state_task():
    """
    PROMO-3A4: periodická convergence mezi DESIRED render state (Campaign >
    ERP Promotion > Base přes canonical `resolve_effective_pricing` +
    template/background/fingerprint) a APPLIED render state
    (`device.applied_fingerprint`) — viz
    `esl_update_service.reconcile_campaign_render_state` docstring pro plnou
    architekturu. Na rozdíl od `reconcile_promotion_prices_task` (jen cena)
    zachytí i drift beze změny ceny (jiné pozadí, šablona, display_options).
    Stateless — vynechaná iterace beatu nic neztratí.
    """
    # 8A-SCALE-1G: kandidáti řízení změnami + rolující průchod, po částech (app/services/incremental_jobs.py).
    from app.services import incremental_jobs

    db = SessionLocal()
    try:
        return incremental_jobs.run_campaign_reconcile(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.cleanup_refresh_sessions", ignore_result=True)
@singleton("cleanup_refresh_sessions", ttl_seconds=3600)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def cleanup_refresh_sessions_task():
    """SEC-PROD-4: idempotentní, dávkový úklid refresh_sessions po uplynutí retence (viz session_service)."""
    from app.services.session_service import cleanup_sessions

    db = SessionLocal()
    try:
        return cleanup_sessions(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.dispatch_notifications", ignore_result=True)
@singleton("dispatch_notifications", ttl_seconds=120)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def dispatch_notifications_task():
    """
    NOTIFY-2: odešle splatné e-mailové digesty z outboxu (`notification_deliveries`).
    Vypnutý e-mailový kanál (NOTIFY_EMAIL_ENABLED=false, default) = žádné síťové spojení.
    Vrací počítadla (errors > 0 -> ops warning přes periodic_task_runs).
    """
    from app.services.notification_dispatcher import dispatch_pending

    db = SessionLocal()
    try:
        return dispatch_pending(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.poll_device_states", ignore_result=True)
def poll_device_states():
    """
    Pravidelný monitoring (spec bod 38, 12. fáze): pro každé zařízení vynutí
    readback stavu (`confirm_device_state`) a vygeneruje notifikace pro
    ESL offline, nízkou baterii a OUT_OF_SYNC. Toto je jediné pravidelné
    místo, které aktualizuje actual_state mimo přímou reakci na update job —
    zajišťuje, že i zařízení, na která se dlouho nesahalo, mají čerstvý stav.

    OFFLINE ALERT LIFECYCLE (viz esl_update_service.reconcile_offline_state):
    TĚSNĚ PO `confirm_device_state` se navíc zavolá `reconcile_offline_state` —
    spravuje vznik/dedup/auto-resolve `ESL_OFFLINE` SystemEvent (zámek na
    ESLDevice proti souběžným běhům, stejný princip jako u battery níže).
    Nahrazuje dřívější inline `previous_status` porovnání, které bylo náchylné
    na duplicitní eventy při dvou souběžných bězích této funkce a nikdy
    event nevyřešilo (viz docstring `reconcile_offline_state`). Nezasahuje do
    `device.status`/`sync_status` — ty už nastavil `confirm_device_state`.

    OFFLINE RECOVERY (viz esl_update_service.reconcile_device_after_recovery):
    TĚSNĚ PO `confirm_device_state` se pro každé zařízení navíc zavolá
    `reconcile_device_after_recovery` — pokud čerstvý readback ukázal, že
    zařízení je ONLINE, ale `sync_status == OUT_OF_SYNC` (typicky: zařízení
    bylo offline, cena se mezitím změnila, automatický retry se vyčerpal do
    FAILED, a teď se zařízení samo vrátilo online), vytvoří se a rovnou
    zpracuje NOVÝ resync ESLUpdateJob (reason="AUTO_RECONCILIATION") — stejnou
    `process_update_job` pipeline jako manuální/naplánovaný update. Starý
    FAILED job/item se NIKDY nepřepisuje (je to nový, samostatný job).
    Idempotence a race ochrana proti duplicitním recovery jobům je uvnitř
    `reconcile_device_after_recovery` (řádkový zámek na ESLDevice + kontrola
    `has_pending_update_job`) — zde se jen zavolá a při úspěšném dokončení
    (IN_SYNC) se pošle `notify_device_recovered`.

    Notifikace pro trvající problém (ESL_OFFLINE, LOW_BATTERY) se vytváří jen
    při vzniku nového incidentu — zdrojem pravdy je existence AKTIVNÍHO
    (nevyřešeného) `SystemEvent` (`find_active_event`), ne porovnání se
    stavem z předchozího pollu. `notify_*` funkce navíc mají zapnutou
    deduplikaci na úrovni nevyřešených událostí (viz
    notification_service.emit_event(dedupe=True)) jako druhou pojistku proti
    duplicitám.

    BATTERY LIFECYCLE (viz esl_update_service.reconcile_battery_state):
    TĚSNĚ PO `confirm_device_state` se navíc zavolá `reconcile_battery_state` —
    spravuje jak `device.status == LOW_BATTERY` (s hysterezí mezi
    `settings.LOW_BATTERY_WARNING_THRESHOLD` a `settings.LOW_BATTERY_RECOVERY_THRESHOLD`),
    tak celý lifecycle příslušné `SystemEvent` (vznik, dedup PROTI SOUBĚŽNÝM
    běhům přes zámek na ESLDevice, automatický `resolve` při zotavení baterie).
    Nahrazuje dřívější inline `previous_battery`/`is_low_battery` porovnání,
    které bylo náchylné na duplicitní eventy při dvou souběžných bězích této
    funkce (viz docstring `reconcile_battery_state`).
    """
    # OPS-2: počítadla pro periodic_task_runs.last_result (errors > 0 -> ops warning).
    result = {"tenants_checked": 0, "devices_checked": 0, "errors": 0, "recovery_suppressed": 0}

    # PERF-2A OVERLAP: nejvýš jeden logický poll v celém nasazení (víc workerů/kontejnerů).
    # Přeskočený běh vrací `skipped` — celery_observability ho zapíše jako last_skipped_at,
    # NIKDY jako úspěšný poll (last_succeeded_at se nemění, stale detekce zůstává pravdivá).
    from app.core.task_lock import TaskLock
    from app.services.ops_service import get_redis_client

    lock = TaskLock(get_redis_client(), POLL_LOCK_NAME, ttl_seconds=POLL_LOCK_TTL_SECONDS)
    try:
        acquired = lock.acquire()
    except Exception:  # noqa: BLE001 — bez ověřitelného locku raději nepollovat (overlap = dvojí zátěž)
        logger.exception("poll_device_states_lock_unavailable")
        return {**result, "skipped": "lock_unavailable", "errors": 1}
    if not acquired:
        logger.warning("poll_device_states_skipped_overlap", extra={"lock_ttl_ms": _safe_ttl(lock)})
        return {**result, "skipped": "overlap"}
    try:
        return _poll_all_devices(result, lock)
    finally:
        try:
            lock.release()
        except Exception:  # noqa: BLE001 — lock pak sám vyprší po TTL
            logger.exception("poll_device_states_lock_release_failed")


def _safe_ttl(lock) -> int | None:
    try:
        return lock.holder_ttl_ms()
    except Exception:  # noqa: BLE001
        return None


def _poll_all_devices(result: dict, lock) -> dict:
    """8A-SCALE-1G: průchod po bránách s hromadným čtením a rozložením do vln (app/services/gateway_poll.py). Adaptér
    bez hromadného čtení a zařízení bez gateway jdou dál cestou po zařízení (`poll_one_device`)."""
    from app.services import gateway_poll

    spread = 0.0 if (settings.ENVIRONMENT == "e2e" and settings.E2E_FAST_SCHEDULE) else settings.POLL_SPREAD_SECONDS
    return gateway_poll.run_pass(result, lock, poll_device=poll_one_device, poll_observed=poll_observed_devices,
                                 spread=spread, batch=POLL_BATCH_SIZE)


def _poll_all_devices_per_device(result: dict, lock) -> dict:
    """
    PERF-2A: kandidáti jako SKALÁRNÍ (device_id, tenant_id) dvojice jedním dotazem (jen aktivní
    tenanti, stejně jako dřív) — žádné ORM objekty tenantů/zařízení držené přes tisíce commitů
    (dřív každý commit/rollback expiroval celou identity map a každé zařízení se opakovaně
    lazy-reloadovalo). Zpracování po dávkách POLL_BATCH_SIZE: každá dávka má vlastní DB spojení
    vázané na krátkou Session (bez pre-ping checkoutu pro každou transakci), identity map se po
    každém zařízení vyprázdní (paměť omezená velikostí jednoho zařízení). Každé zařízení = vlastní
    krátká transakce (viz poll_one_device) — selhání jednoho neovlivní ostatní, částečný postup
    zůstává zapsaný. Po každé dávce se prodlouží overlap lock; ztracený lock = okamžitý konec.
    """
    from sqlalchemy import select

    from app.db.session import engine

    db = SessionLocal()
    try:
        tenant_ids = db.execute(select(Tenant.id).where(Tenant.is_active.is_(True))).scalars().all()
        candidates = db.execute(
            select(ESLDevice.id, ESLDevice.tenant_id, ESLDevice.provider_connection_id, ESLDevice.store_id, ESLDevice.gateway_id)
            .join(Tenant, Tenant.id == ESLDevice.tenant_id)
            # 8A-2B-6: vyřazené zařízení už není hardware cíl — žádný dotaz, žádná operace.
            .where(Tenant.is_active.is_(True), ESLDevice.lifecycle_status != DeviceLifecycle.RETIRED.value)
            .order_by(ESLDevice.tenant_id, ESLDevice.id)
        ).all()
    finally:
        db.close()
    result["tenants_checked"] = len(tenant_ids)
    # 8A-2B-8: trasy, přes které teď nemá smysl číst (OFFLINE gateway, ne-CLOSED circuit) — DVA dotazy na celý běh.
    # Zařízení za nimi se přeskočí: žádné I/O, žádný ESL_OFFLINE incident na zařízení (výpadek hlásí incident gateway).
    session = SessionLocal()
    try:
        blocked = gateway_health.blocked_routes(session)
        # 8A-2B-11: prodejny mimo LIVE (SHADOW / PAUSED) — JEDEN dotaz na celý běh. Jejich zařízení se nečtou:
        # mimo LIVE nejde na hardware nic, ani dotaz na stav. (Readback starého obsahu by navíc u zařízení
        # s připraveným novým desired obsahem vypadal jako DRIFT.) Health gateway vyhodnocuje dál jiný task.
        non_live = store_mode_lookup.load_non_live(session)
    finally:
        session.close()
    result.setdefault("skipped_connectivity", 0)
    result.setdefault("gateway_observations", 0)
    reachable = [row for row in candidates if not blocked.covers(row.provider_connection_id, row.store_id, row.gateway_id)]
    result["skipped_connectivity"] = len(candidates) - len(reachable)
    candidates = [row for row in reachable if row.store_id not in non_live]
    result["skipped_store_mode"] = len(reachable) - len(candidates)

    for start in range(0, len(candidates), POLL_BATCH_SIZE):
        if start and not lock.extend():
            result["errors"] += 1
            result["lock_lost"] = True
            logger.error("poll_device_states_lock_lost", extra={"devices_checked": result["devices_checked"]})
            break
        batch = candidates[start:start + POLL_BATCH_SIZE]
        connection = engine.connect()
        db = SessionLocal(bind=connection)
        try:
            # 8A-2B-3: provider connection celé dávky JEDNÍM dotazem — AdapterContext se pak skládá
            # bez dotazu na každé zařízení (viz app/hardware/compat.py).
            prefetch_provider_connections(db, {row.tenant_id for row in batch})
            # 8A-2B-6: dotazy celé dávky se připraví JEDNÍM čtením (trasa, kontext, desired verze) a čtecí
            # transakce skončí — vlastní dotaz na hardware pak běží bez transakce a bez zámku zařízení.
            observations = _prepare_batch_observations(db, [row.id for row in batch])
            routes: dict = {}
            for row in batch:
                device_id, tenant_id = row.id, row.tenant_id
                if connection.invalidated:
                    # Spojení spadlo uprostřed dávky — zbytek dávky dostane nové spojení.
                    db.close()
                    connection.close()
                    connection = engine.connect()
                    db = SessionLocal(bind=connection)
                result["devices_checked"] += 1
                poll_one_device(db, tenant_id, device_id, result, prepared=observations.get(device_id),
                                gateway_id=row.gateway_id, routes=routes)
                db.expunge_all()
            if routes:
                # 8A-2B-8: JEDNO pozorování trasy na gateway a dávku (ne na zařízení), bez dalšího I/O.
                result["gateway_observations"] += gateway_health.record_poll_routes(db, routes, now=datetime.now(timezone.utc))
        finally:
            db.close()
            connection.close()
    return result


def _prepare_batch_observations(db, device_ids: list) -> dict:
    """Připraví nezávislé dotazy pro dávku zařízení jedním SELECTem a ukončí čtecí transakci. Vrací
    {device_id: (pozorování, hardware_id)}; zařízení, které mezitím zmizelo, v mapě chybí."""
    observations = {
        device.id: (begin_device_observation(device), device.hardware_id)
        for device in db.query(ESLDevice).filter(ESLDevice.id.in_(device_ids))
    }
    db.rollback()
    db.expunge_all()
    return observations


def poll_observed_devices(db, tenant_id, items: list, result: dict, *, gateway_id=None) -> None:
    """
    8A-SCALE-1G (ADR 8A-SCALE-1G/10): zařízení, která hromadné porovnání gateway neuzavřelo (změna obsahu, stavu, baterie,
    incident) — `items` = [(device_id, pozorování, hardware_id, výsledek hromadného dotazu)]. Po částech
    POLL_OBSERVED_CHUNK zařízení: JEDNA krátká transakce na část místo jedné na zařízení. Rozhodnutí na zařízení dělají
    tytéž funkce jako `poll_one_device` (apply_device_observation, apply_offline_state, apply_battery_state) nad týmiž
    daty: zámek (SKIP LOCKED), otevřené incidenty a rozpracované odeslání se čtou POD zámkem jedním dotazem na část.
    Selže-li rozhodnutí části, část se vrátí a její zařízení projdou `poll_one_device` po jednom (chyba jednoho zařízení
    neshodí ostatní, jako dřív). Recovery (nový resync job) po commitu části, jen u zařízení bez čekající položky.
    """
    size = settings.POLL_OBSERVED_CHUNK
    for start in range(0, len(items), size):
        chunk = items[start:start + size]
        try:
            recovery = _poll_observed_chunk(db, tenant_id, chunk, result)
        except Exception:  # noqa: BLE001 — část se vrátí a projde po jednom zařízení
            db.rollback()
            db.expunge_all()
            logger.warning("poll_observed_chunk_fallback", exc_info=True,
                           extra={"tenant_id": str(tenant_id), "devices": len(chunk)})
            for device_id, observation, hardware_id, status in chunk:
                poll_one_device(db, tenant_id, device_id, result, prepared=(observation, hardware_id),
                                gateway_id=gateway_id, routes=None, observed=status)
                db.expunge_all()
            continue
        settle_job_statuses(db)
        for device_id in recovery:
            _recover_after_poll(db, tenant_id, device_id, result)
        db.expunge_all()


def _poll_observed_chunk(db, tenant_id, chunk: list, result: dict) -> list:
    """Jedna část `poll_observed_devices`: zámek, rozhodnutí, commit. Vrací zařízení, u kterých stav po readbacku
    ukazuje na recovery a nemají čekající položku (stejná podmínka a kontrola jako `reconcile_device_after_recovery`)."""
    from app.services.notifications import RECIPIENT_CACHE

    if db.in_transaction():
        db.commit()
    db.info[RECIPIENT_CACHE] = {}      # příjemci incidentů části: jednou na transakci (ADR 8A-SCALE-1G/10)
    try:
        return _decide_observed_chunk(db, tenant_id, chunk, result)
    finally:
        db.info.pop(RECIPIENT_CACHE, None)


def _decide_observed_chunk(db, tenant_id, chunk: list, result: dict) -> list:
    from app.services.esl_update_service import (
        apply_battery_state, apply_offline_state, open_display_sends, pending_update_device_ids,
    )
    from app.services.notification_service import find_active_events_for

    by_id = {item[0]: item for item in chunk}
    # Poll je NEKRITICKÝ zapisovatel (ADR 8A-SCALE-1F/8): zařízení, které drží operace, přeskočí (SKIP LOCKED).
    locked = (db.query(ESLDevice).filter(ESLDevice.id.in_(list(by_id))).order_by(ESLDevice.id)
              .populate_existing().with_for_update(key_share=True, skip_locked=True).all())
    if len(locked) < len(chunk):
        result["skipped_locked"] = result.get("skipped_locked", 0) + len(chunk) - len(locked)
    if not locked:
        db.rollback()
        return []
    events = find_active_events_for(db, tenant_id=tenant_id, entity_type="ESLDevice",
                                    entity_ids=[str(d.id) for d in locked], event_types=POLL_DEVICE_INCIDENT_TYPES)
    sends = open_display_sends(db, [d.id for d in locked])
    candidates = []
    for device in locked:
        _device_id, observation, _hardware_id, status = by_id[device.id]
        active = events.get(str(device.id), {})
        confirm_device_state(db, device, active_events=active, observed=(observation, status),
                             open_send=sends.get(device.id))
        apply_offline_state(db, device, active.get("ESL_OFFLINE"))
        apply_battery_state(db, device, active.get("LOW_BATTERY"))
        if (device.status != ESLStatus.OFFLINE and device.sync_status == SyncStatus.OUT_OF_SYNC
                and device.desired_price is not None):
            candidates.append(device.id)
    busy = pending_update_device_ids(db, tenant_id=tenant_id, device_ids=candidates) if candidates else set()
    db.commit()
    return [device_id for device_id in candidates if device_id not in busy]


def _recover_after_poll(db, tenant_id, device_id, result: dict) -> None:
    """Krok 7) `poll_one_device` pro jedno zařízení (vlastní zámek a transakce v `reconcile_device_after_recovery`)."""
    try:
        device = db.get(ESLDevice, device_id)
        if device is None:
            return
        recovery_job = reconcile_device_after_recovery(db, device, stats=result)
        if recovery_job is not None:
            process_update_job(db, recovery_job)
            db.refresh(device)
            if device.sync_status == SyncStatus.IN_SYNC:
                notify_device_recovered(
                    db, tenant_id=tenant_id, device_id=str(device.id),
                    hardware_id=device.hardware_id, price=device.actual_price,
                )
    except Exception:  # noqa: BLE001 — jedno zařízení nesmí shodit celý polling cyklus
        result["errors"] = result.get("errors", 0) + 1
        logger.exception("poll_device_states_device_failed",
                         extra={"tenant_id": str(tenant_id), "device_id": str(device_id), "hardware_id": None})
        db.rollback()


def poll_one_device(db, tenant_id, device, result: dict, *, prepared=None, gateway_id=None, routes: dict | None = None,
                    observed=None) -> None:
    """
    Jeden krok `poll_device_states` pro JEDNO zařízení (RECOVERY-2: vytčeno, aby šla přesně tato
    produkční sekvence testovat pro jedno zařízení). `device` = ESLDevice nebo jeho id.
    `result` = počítadla tasku (errors, recovery_suppressed). `prepared` = dotaz připravený pro
    celou dávku (`_prepare_batch_observations`); bez něj si ho funkce připraví sama.

    8A-2B-6 — dotaz na hardware běží MIMO transakci; periodický poll je POZOROVÁNÍ, nezakládá
    hardware operaci (jeden řádek na každý poll by při 250k ESL znamenal obrovskou historii):
    0) snímek pro dotaz (trasa, kontext, desired verze) -> konec čtecí transakce -> `query()` bez
       řádkového zámku. Zastaralý výsledek (desired obsah se mezitím změnil / právě se odesílá)
       pozná `apply_device_observation` a důkaz o obsahu nezapíše.
    PERF-2A — výsledek pak JEDNA krátká transakce:
    1) `SELECT ... FOR UPDATE` zařízení (čerstvá data, zámek drží až do commitu — tentýž zámek,
       který dřív braly zvlášť reconcile_offline_state a reconcile_battery_state),
    2) otevřené incidenty zařízení (ESL_OFFLINE/LOW_BATTERY/PRICE_MISMATCH/UPDATE_FAILED) JEDNÍM
       dotazem (partial index nad otevřenými eventy) místo ~4 samostatných lookupů,
    3) zápis readbacku: desired/actual/sync_status + PRICE_MISMATCH/UPDATE_FAILED (confirm_device_state),
    4) ESL_OFFLINE lifecycle (apply_offline_state), 5) LOW_BATTERY + hystereze (apply_battery_state),
    6) commit — stav zařízení a eventy atomicky (dřív mezistav mezi commity krátce viditelný),
    7) recovery job po návratu online (reconcile_device_after_recovery + process_update_job) —
       beze změny, vlastní zámek/transakce, jen když stav po readbacku na recovery ukazuje.
    8A-SCALE-1G: `observed` = výsledek, který už přinesl hromadný dotaz gateway (app/services/gateway_poll.py) —
    zařízení se znovu nečte, krok 0) se přeskočí.
    """
    from app.services.esl_update_service import apply_battery_state, apply_offline_state
    from app.services.notification_service import find_active_events

    device_id = device.id if isinstance(device, ESLDevice) else device
    tenant_id_str, device_id_str, hardware_id = str(tenant_id), str(device_id), None
    try:
        if prepared is None:
            snapshot = db.query(ESLDevice).filter(ESLDevice.id == device_id).populate_existing().one_or_none()
            if snapshot is None:  # mezitím smazáno
                db.rollback()
                return
            prepared = (begin_device_observation(snapshot), snapshot.hardware_id)
            db.rollback()  # konec čtecí transakce — dotaz na hardware běží bez ní
        elif db.in_transaction():
            # Zbytek transakce z předchozího zařízení dávky (čtení po commitu recovery kroku) — ukončit
            # stejně, jako by ji dřív ukončil commit tohoto zařízení.
            db.commit()
        observation, hardware_id = prepared
        status_result = observed if observed is not None else observation.query()
        if routes is not None and gateway_id is not None:
            # 8A-2B-8: co dotaz řekl o TRASE (ne o zařízení): gateway / prodejna nedosažitelná, nebo gateway odpověděla.
            scope = connectivity_scope_of(status_result.outcome_class, status_result.error_code)
            if scope in ROUTE_SCOPES:
                # Nedostupná TRASA není stav zařízení: žádný zápis do zařízení, žádný ESL_OFFLINE incident — výpadek
                # hlásí incident gateway / prodejny.
                routes[gateway_id] = status_result.error_code
                db.rollback()
                return
            elif status_result.outcome_class is not OutcomeClass.UNKNOWN_OUTCOME:
                routes.setdefault(gateway_id, True)

        # 8A-SCALE-1F (ADR 8A-SCALE-1F/8): poll je NEKRITICKÝ zapisovatel — řádek zařízení, který právě drží příprava
        # nebo finalizace operace, přeskočí (SKIP LOCKED) místo čekání. Stav takového zařízení se právě mění a
        # zapíše ho operace sama; pozorování přinese další průchod pollu. Poll tak finalizaci nikdy neblokuje.
        locked = (
            db.query(ESLDevice)
            .filter(ESLDevice.id == device_id)
            .populate_existing()
            .with_for_update(key_share=True, skip_locked=True)
            .one_or_none()
        )
        if locked is None:  # mezitím smazáno, nebo ho právě drží operace
            result["skipped_locked"] = result.get("skipped_locked", 0) + 1
            db.rollback()
            return
        hardware_id = locked.hardware_id
        active = find_active_events(
            db, tenant_id=locked.tenant_id, entity_type="ESLDevice", entity_id=str(locked.id),
            event_types=POLL_DEVICE_INCIDENT_TYPES,
        )
        confirm_device_state(db, locked, active_events=active, observed=(observation, status_result))

        # Offline alert lifecycle (vznik/dedup/auto-resolve ESL_OFFLINE) — PŘED battery/recovery,
        # které čtou už ustálený status/sync_status z confirm_device_state.
        apply_offline_state(db, locked, active.get("ESL_OFFLINE"))
        # Battery alert lifecycle (LOW_BATTERY s hysterezí).
        apply_battery_state(db, locked, active.get("LOW_BATTERY"))

        # Recovery kandidát = přesně podmínky, na které reconcile_device_after_recovery sám
        # vrací None bez dotazu (OFFLINE / ne OUT_OF_SYNC / bez desired_price).
        needs_recovery = (
            locked.status != ESLStatus.OFFLINE
            and locked.sync_status == SyncStatus.OUT_OF_SYNC
            and locked.desired_price is not None
        )
        db.commit()
        # 8A-2B-6: pozorování mohlo potvrdit obsah, na který čekala hardware operace — dorovnat joby.
        settle_job_statuses(db)
        if not needs_recovery:
            return

        # Offline recovery: ONLINE + OUT_OF_SYNC -> nový resync job (idempotence/race ochrana
        # uvnitř reconcile_device_after_recovery). RECOVERY-2: identická deterministická config
        # chyba -> potlačeno (počítadlo result["recovery_suppressed"]).
        device = locked
        recovery_job = reconcile_device_after_recovery(db, device, stats=result)
        if recovery_job is not None:
            process_update_job(db, recovery_job)
            db.refresh(device)
            if device.sync_status == SyncStatus.IN_SYNC:
                notify_device_recovered(
                    db, tenant_id=tenant_id, device_id=str(device.id),
                    hardware_id=device.hardware_id, price=device.actual_price,
                )
    except Exception:  # noqa: BLE001 — jedno zařízení nesmí shodit celý polling cyklus
        result["errors"] = result.get("errors", 0) + 1
        logger.exception(
            "poll_device_states_device_failed",
            extra={"tenant_id": tenant_id_str, "device_id": device_id_str, "hardware_id": hardware_id},
        )
        db.rollback()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.evaluate_gateway_health", ignore_result=True)
@singleton("evaluate_gateway_health", ttl_seconds=120)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def evaluate_gateway_health_task():
    """8A-2B-8: jedno dávkové vyhodnocení gateway health (viz gateway_health_service.evaluate). Stateless —
    vynechaná iterace nic neztratí; stav je v PostgreSQL. Vrací počítadla (errors > 0 -> ops warning)."""
    db = SessionLocal()
    try:
        return gateway_health.evaluate(db)
    finally:
        db.close()


# ignore_result: výsledek nikdo nečte (evidence běhu je v periodic_task_runs, souhrn v PostgreSQL).
@celery_app.task(name="app.worker.recompute_store_summaries", ignore_result=True)
@singleton("recompute_store_summaries", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def recompute_store_summaries_task():
    """8A-2B-9: jeden dávkový přepočet store_operational_summary (viz store_summary_service.recompute). Stateless —
    vynechaná iterace nic neztratí, jen souhrn o interval zestárne (API ho po 3 intervalech označí jako stale)."""
    from app.services import store_summary_service

    db = SessionLocal()
    try:
        return store_summary_service.recompute(db)
    finally:
        db.close()


# ignore_result: výsledek nikdo nečte (evidence běhu je v periodic_task_runs).
@celery_app.task(name="app.worker.gc_rendered_artifacts", ignore_result=True)
@singleton("gc_rendered_artifacts", ttl_seconds=3600)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def gc_rendered_artifacts_task():
    """8A-2B-10: smaže nereferencované artefakty renderu starší než RENDER_ARTIFACT_GC_GRACE_DAYS (viz
    artifact_service.collect_garbage). Bounded: nejvýš 20 dávek po 500 za běh; zbytek vezme další hodina.
    Nikdy nemaže artefakt chráněný operací (ne-terminální, poslední operace zařízení, desired / potvrzený obsah)."""
    from app.services import artifact_service

    db = SessionLocal()
    try:
        return artifact_service.collect_garbage(db)
    finally:
        db.close()


@celery_app.task(name="app.worker.observe_selling_prices", ignore_result=True)
@singleton("observe_selling_prices", ttl_seconds=300)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def observe_selling_prices_task():
    """8A-2B-11B: periodický záznam historie prodejní ceny pro všechny aktivní tenanty (append-only; nový řádek jen
    při změně výsledné ceny). Stateless — vynechaná iterace jen posune začátek platnosti o periodu."""
    # 8A-SCALE-1G: dvojice řízené změnami + rolující průchod, po částech (app/services/incremental_jobs.py).
    from app.services import incremental_jobs

    db = SessionLocal()
    try:
        return incremental_jobs.run_selling_price_observation(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.compare_pos_prices", ignore_result=True)
@singleton("compare_pos_prices", ttl_seconds=1500)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def compare_pos_prices_task():
    """8A-2B-11: periodické porovnání cen s pokladnou (viz pos_comparison_service.run_all). Stateless — vynechaná
    iterace nic neztratí; rozdíly se jen hlásí, nic se neopravuje. Vrací počítadla (errors > 0 -> ops warning)."""
    from app.services import pos_comparison_service

    db = SessionLocal()
    try:
        return pos_comparison_service.run_all(db)
    finally:
        db.close()


# ignore_result: stav události je v PostgreSQL; zveřejnění ani dokončení nečeká na result backend.
@celery_app.task(name="app.worker.process_inbox_event", ignore_result=True)
def process_inbox_event_task(event_id: str):
    """8A-2B-11: zpracování JEDNÉ uložené události inboxu (zpráva nese jen ID řádku). Duplicitní doručení je
    bezpečné — řádek, který už není RECEIVED, se přeskočí."""
    import uuid as uuid_lib

    from app.services import inbox_service

    db = SessionLocal()
    try:
        return inbox_service.process_event(db, uuid_lib.UUID(event_id))
    finally:
        db.close()


def enqueue_inbox_event(event_id: str) -> None:
    """Jediné místo, které posílá událost inboxu do Celery. Zveřejnění je ohraničené jako u hardware operací:
    nedostupný broker se pozná rychle a událost zůstává v PostgreSQL pro sweep."""
    process_inbox_event_task.apply_async(args=[event_id], retry=True, retry_policy=_PUBLISH_RETRY)


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.sweep_callback_inbox", ignore_result=True)
@singleton("sweep_callback_inbox", ttl_seconds=120)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def sweep_callback_inbox_task():
    """8A-2B-11: periodický sweep nezpracovaných událostí inboxu (viz inbox_service.sweep)."""
    from app.services import inbox_service

    db = SessionLocal()
    try:
        return inbox_service.sweep(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.apply_privacy_retention", ignore_result=True)
@singleton("apply_privacy_retention", ttl_seconds=21600)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def apply_privacy_retention_task():
    """8A-2B-12B: denní retence osobních údajů (app/services/privacy_service.py). Vrací počty po kategoriích —
    `eligible` (po lhůtě) a `processed` (změněno); při RETENTION_ENABLED=false je to dry-run a `processed` je 0.
    Řádky auditu ani shelf_price_history se nemažou."""
    from app.services import privacy_service

    db = SessionLocal()
    try:
        return privacy_service.run_retention(db)
    finally:
        db.close()


# ignore_result (polling hygiena po soaku A): výsledek nikdo nečte, evidence běhu je v periodic_task_runs.
@celery_app.task(name="app.worker.apply_operational_retention", ignore_result=True)
@singleton("apply_operational_retention", ttl_seconds=21600)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def apply_operational_retention_task():
    """8A-SCALE-1G: retence provozních dat (app/services/data_retention_service.py). Bez RETENTION_ENABLED dry-run."""
    from app.services import data_retention_service

    db = SessionLocal()
    try:
        report = data_retention_service.run(db)
        return {"mode": report["mode"], **{f"{k}_processed": v for k, v in report["processed"].items()}}
    finally:
        db.close()


@celery_app.task(name="app.worker.apply_price_data_retention", ignore_result=True)
@singleton("apply_price_data_retention", ttl_seconds=21600)   # 8A-SCALE-1G: nejvýš jeden běh (ADR 8A-SCALE-1G/3)
def apply_price_data_retention_task():
    """8A-2B-11: denní retence — shelf_price_history (SHELF_PRICE_HISTORY_RETENTION_DAYS), běhy / rozdíly / ceny
    pokladny (POS_*_RETENTION_DAYS) a zpracovaný inbox (INBOX_RETENTION_DAYS). Po dávkách, ohraničeně."""
    from app.services import inbox_service, pos_comparison_service, price_evidence_service, pricing_service

    db = SessionLocal()
    try:
        return {"shelf_price_history": price_evidence_service.apply_retention(db),
                "pos": pos_comparison_service.apply_retention(db), "inbox": inbox_service.apply_retention(db),
                # 8A-2B-11B: historie prodejní ceny (cenová evidence, nejméně 3 roky).
                "selling_price_history": pricing_service.apply_price_history_retention(db)}
    finally:
        db.close()
