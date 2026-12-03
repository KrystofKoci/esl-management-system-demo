"""
PROMO-2.1 / PROMO-2.1B: stale RETRYING recovery / pending-job durability.

Root cause (viz esl_update_service.py docstringy): Celery/Redis defaultně
`task_acks_late=False`, takže naplánovaná retry zpráva (`apply_async(countdown=...)`)
je potvrzena hned při přijetí workerem, ne až po doběhnutí úlohy. Pokud worker
mezitím spadne/restartuje, zpráva je ztracená a item zůstává RETRYING navždy —
a přes starou (job-status-based) "pending" definici navždy blokoval
`reconcile_device_after_recovery`/`reconcile_promotion_prices` pro dané zařízení.

PROMO-2.1B (tento soubor): oprava dvou problémů zjištěných při semantické
verifikaci PROMO-2.1:

A) `item.attempts` smí růst VÝHRADNĚ při skutečně ZAHÁJENÉM `process_job_item`
   volání (inkrementuje se JEDNOU na vrcholu té funkce). Sweeper
   (`recover_stale_retrying_items`) `attempts` NIKDY neinkrementuje — jen
   znovu naplánuje STEJNÝ, dosud neproveden ý pokus (posune `next_retry_at`).
   Terminal FAILED kvůli vyčerpanému budgetu proto může nastat JEN uvnitř
   `process_job_item`, nikdy jako přímý důsledek sweeperu (ten má už jen
   DEFENZIVNÍ finalizační větev pro nekonzistentní data).

B) Sweeper recovery je serializovaná proti reconciliation (`reconcile_device_
   after_recovery`/`reconcile_promotion_prices`) přes SPOLEČNÝ zámek na
   `ESLDevice` (zamyká se JAKO PRVNÍ, item se zamyká/znovunačítá až potom).
   Pokud sweeper po získání device zámku zjistí, že mezitím vznikl nový
   pending job pro stejné zařízení, starý stale item TERMINÁLNĚ uzavře jako
   `JobStatus.CANCELLED` ("supersede") místo aby ho reaktivoval — nikdy
   nemohou existovat dvě "executable" update cesty pro stejné zařízení
   současně.

Spouštění: `docker compose exec backend python -m pytest tests/test_stale_retry_recovery.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJob, ESLUpdateJobItem
from app.models.product import Product, Promotion
from app.services.esl_update_service import (
    STALE_RETRY_GRACE, create_update_job, process_update_job, process_job_item, retry_job_item,
    has_pending_update_job, recover_stale_retrying_items, reconcile_promotion_prices,
    reconcile_device_after_recovery, recompute_job_status,
)
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter

NOW = datetime.now(timezone.utc)


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    product = Product(tenant_id=tenant.id, name=f"Stale Retry Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Stale Retry Template {suffix}", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(product)
    db.refresh(template)

    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default",
                   "size": 18, "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    db.commit()

    hw_id = f"STALE-RETRY-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def _induce_retrying(db: Session, tenant, admin_user, device) -> tuple[ESLUpdateJob, ESLUpdateJobItem]:
    """Vytvoří job a nechá PRÁVĚ JEDEN neúspěšný pokus (bez celery_eager, tedy
    bez skutečného provedení naplánovaného retry) — item skončí RETRYING,
    attempts=1 (jedna SKUTEČNÁ `process_job_item` execution), next_retry_at
    nastaveno automaticky. Vedlejší efekt: `device.sync_status=OUT_OF_SYNC`,
    což je přesně stav, za kterého `reconcile_device_after_recovery` může
    vytvořit nový job (používáno v race testech B6-B8)."""
    simulator: SimulatorAdapter = get_adapter("simulator")
    # 8A-2B-6: RETRYING vzniká jen z DOČASNÉHO selhání; trvalé odmítnutí (always_fail) končí hned FAILED.
    simulator.set_fail_next_n_updates(device.hardware_id, 99)
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
    process_update_job(db, job, user_id=admin_user.id)
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
    db.refresh(item)
    assert item.status == JobStatus.RETRYING and item.attempts == 1
    return job, item


def _exhaust_attempts_via_real_executions(db: Session, job: ESLUpdateJob, item: ESLUpdateJobItem) -> ESLUpdateJobItem:
    """Zavolá `process_job_item` napřímo (žádný sweeper, žádný Celery/broker),
    dokud item nedosáhne terminálního stavu (FAILED, dočasné selhání musí být
    aktivní) — čistě REÁLNÉ executions, bez jakékoliv sweeperem vyvolané
    "phantom" inkrementace. `process_job_item` samo `job.status` nepřepočítává
    (to dělá volající, viz `process_update_job`) — uděláme to tu ručně, aby
    `job` po návratu odráželo skutečný stav (stejná garance jako v produkci)."""
    while item.status == JobStatus.RETRYING:
        process_job_item(db, job, item)
        db.refresh(item)
    recompute_job_status(db, job)
    return item


def _stale_ify(db: Session, item: ESLUpdateJobItem, *, now: datetime, extra: timedelta = timedelta(seconds=30)) -> None:
    item.next_retry_at = now - STALE_RETRY_GRACE - extra
    db.commit()


# --- 1. retry nastaví next_retry_at ------------------------------------------------------

def test_retry_sets_next_retry_at(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="1")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        assert item.next_retry_at is not None
        assert now < item.next_retry_at <= now + timedelta(seconds=30)
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


# --- 2. normální RETRYING před deadline není stale ---------------------------------------

def test_normal_retrying_before_deadline_is_not_stale(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="2")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        next_retry_before = item.next_retry_at

        recover_stale_retrying_items(db, now=datetime.now(timezone.utc))

        # Sweeper je globální (celá test DB) — v dlouhém běhu suite mohou jiné testy
        # zanechat RETRYING itemy, které mezitím zestárnou za STALE_RETRY_GRACE a sweeper
        # je legitimně zotaví. Ověřujeme proto záměr testu: TENTO čerstvý item sweeper
        # nepovažoval za stale a nijak se ho nedotkl (dřív globální items_recovered == 0,
        # což záviselo na délce běhu suite).
        db.refresh(item)
        assert item.status == JobStatus.RETRYING and item.attempts == 1
        assert item.next_retry_at == next_retry_before
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


# =============================================================================================
# A. ATTEMPTS SEMANTIKA (PROMO-2.1B bod 1)
# =============================================================================================

def test_a1_first_real_failure_sets_attempts_1_retrying(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="a1")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        assert item.attempts == 1
        assert item.status == JobStatus.RETRYING
        assert item.next_retry_at is not None
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_a2_stale_sweeper_recovery_without_execution_does_not_increment_attempts(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="a2")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # attempts=1
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)

        result = recover_stale_retrying_items(db, now=now)

        assert result["items_recovered"] == 1
        db.refresh(item)
        assert item.attempts == 1  # KLÍČOVÉ: beze změny — žádná execution neproběhla
        assert item.status == JobStatus.RETRYING
        assert item.next_retry_at is not None and item.next_retry_at > now
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_a3_recovered_real_execution_increments_attempts(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="a3")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # attempts=1
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)
        recover_stale_retrying_items(db, now=now)
        db.refresh(item)
        assert item.attempts == 1  # sweeper sám nezvýšil

        # "recovernutý task následně běží" = skutečné DRUHÉ volání process_job_item.
        process_job_item(db, job, item)
        db.refresh(item)
        assert item.attempts == 2  # teprve TEĎ, po reálné execution
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_a4_two_consecutive_lost_messages_do_not_raise_attempts(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="a4")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # attempts=1
        now1 = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now1)
        recover_stale_retrying_items(db, now=now1)  # 1. "ztracená zpráva" -> recovery
        db.refresh(item)
        assert item.attempts == 1

        now2 = now1 + STALE_RETRY_GRACE + timedelta(minutes=1)
        _stale_ify(db, item, now=now2)
        recover_stale_retrying_items(db, now=now2)  # 2. "ztracená zpráva" -> recovery
        db.refresh(item)
        assert item.attempts == 1  # STÁLE 1 — dvě po sobě jdoucí ztráty, nula executions
        assert item.status == JobStatus.RETRYING
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_a5_terminal_failed_only_after_third_real_execution(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="a5")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # execution #1 -> attempts=1
        assert item.max_attempts == 3

        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)
        recover_stale_retrying_items(db, now=now)  # ztracená zpráva, NE execution
        db.refresh(item)
        assert item.attempts == 1 and item.status == JobStatus.RETRYING

        process_job_item(db, job, item)  # execution #2 (reálná)
        db.refresh(item)
        assert item.attempts == 2 and item.status == JobStatus.RETRYING

        now2 = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now2)
        recover_stale_retrying_items(db, now=now2)  # ztracená zpráva, NE execution
        db.refresh(item)
        assert item.attempts == 2 and item.status == JobStatus.RETRYING

        process_job_item(db, job, item)  # execution #3 (reálná) -> vyčerpán budget
        db.refresh(item)
        assert item.attempts == 3 == item.max_attempts
        assert item.status == JobStatus.FAILED  # teprve po 3 REÁLNÝCH executions, ne 3 ztracených zprávách
        assert item.next_retry_at is None
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_defensive_sweeper_finalizes_failed_only_for_inconsistent_data(db: Session, tenant, admin_user):
    """
    Za normálního provozu RETRYING item VŽDY má `attempts < max_attempts`
    (jinak by `_apply_retry_outcome` uvnitř `process_job_item` rovnou
    nastavilo FAILED přímo tam) — tahle větev sweeperu je čistě DEFENZIVNÍ
    pojistka pro nekonzistentní data, simulovaná zde přímou manipulací
    `item.attempts`.
    """
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="defensive")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # attempts=1
        now = datetime.now(timezone.utc)
        item.attempts = item.max_attempts  # simuluje nekonzistentní data
        # 8A-2B-6: defenzivní větev platí jen pro položku BEZ hardware operace (data z doby před 2B-6);
        # u položky s operací o konečnosti rozhoduje operace, sweeper ji jen probouzí.
        item.hardware_operation_id = None
        _stale_ify(db, item, now=now)

        result = recover_stale_retrying_items(db, now=now)

        assert result["items_finalized_failed"] == 1
        db.refresh(item)
        assert item.status == JobStatus.FAILED
        assert item.next_retry_at is None
        db.refresh(job)
        assert job.status == JobStatus.FAILED
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_success_clears_next_retry_at(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="5a")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        assert item.next_retry_at is not None

        get_adapter("simulator").clear_failure_injection(device.hardware_id)  # další pokus uspěje
        retried = retry_job_item(db, item, user_id=admin_user.id)

        assert retried.status == JobStatus.SUCCESS
        assert retried.next_retry_at is None
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_failed_clears_next_retry_at(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="5b")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        safety_limit = item.max_attempts + 2
        loops = 0
        while item.status == JobStatus.RETRYING and loops < safety_limit:
            item = retry_job_item(db, item, user_id=admin_user.id)
            loops += 1

        assert item.status == JobStatus.FAILED
        assert item.next_retry_at is None
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_repeated_sweeper_run_is_idempotent(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="6")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)

        first = recover_stale_retrying_items(db, now=now)
        assert first["items_recovered"] == 1

        # Okamžitě druhý běh, STEJNÉ `now` — next_retry_at už je posunuté
        # do budoucna, takže item NESMÍ být znovu vybrán jako kandidát.
        second = recover_stale_retrying_items(db, now=now)
        assert second["items_checked"] == 0
        assert second["items_recovered"] == 0
        assert second["items_finalized_failed"] == 0

        db.refresh(item)
        assert item.attempts == 1  # sweeper NIKDY neinkrementuje attempts
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_stale_retrying_no_longer_blocks_has_pending_update_job(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="7")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)  # sweeper zatím NEBĚŽEL

        assert has_pending_update_job(db, tenant_id=tenant.id, device_id=device.id, now=now) is False
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)
        # Úklid: bez tohoto by item zůstal s next_retry_at TRVALE v minulosti
        # a jako stale kandidát by ho vyzvedl i GLOBÁLNÍ sweep v jiném,
        # POZDĚJŠÍM testu stejné pytest session (sdílená DB session-scoped,
        # viz TEST-DB-1) — zkreslil by jeho `items_recovered`.
        recover_stale_retrying_items(db, now=now)


def test_normal_pending_job_still_blocks(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="8")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)  # next_retry_at pár sekund v budoucnu
        now = datetime.now(timezone.utc)

        assert has_pending_update_job(db, tenant_id=tenant.id, device_id=device.id, now=now) is True
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_recovery_of_one_device_does_not_affect_another(db: Session, tenant, admin_user):
    _, device_a = _make_device_with_product(db, tenant, 10.0, suffix="10A")
    _, device_b = _make_device_with_product(db, tenant, 20.0, suffix="10B")
    try:
        job_a, item_a = _induce_retrying(db, tenant, admin_user, device_a)  # attempts=1 -> bude RECOVERED
        job_b, item_b = _induce_retrying(db, tenant, admin_user, device_b)
        # device_b dosáhne FAILED přes 3 REÁLNÉ executions (žádný sweeper) —
        # jeho item tedy VŮBEC není RETRYING, když sweeper poběží, takže ho
        # ani nevybere jako kandidáta.
        item_b = _exhaust_attempts_via_real_executions(db, job_b, item_b)
        assert item_b.status == JobStatus.FAILED and item_b.attempts == item_b.max_attempts

        now = datetime.now(timezone.utc)
        _stale_ify(db, item_a, now=now)

        result = recover_stale_retrying_items(db, now=now)

        assert result["items_recovered"] == 1
        assert result["items_finalized_failed"] == 0  # item_b nebyl vůbec kandidátem

        db.refresh(item_a)
        db.refresh(item_b)
        db.refresh(job_a)
        db.refresh(job_b)

        assert item_a.status == JobStatus.RETRYING and item_a.attempts == 1  # beze změny attempts
        assert job_a.status == JobStatus.RETRYING

        assert item_b.status == JobStatus.FAILED and item_b.attempts == item_b.max_attempts
        assert job_b.status == JobStatus.FAILED
    finally:
        get_adapter("simulator").clear_failure_injection(device_a.hardware_id)
        get_adapter("simulator").clear_failure_injection(device_b.hardware_id)


# =============================================================================================
# B. RACE: sweeper vs. reconciliation (PROMO-2.1B bod 2)
# =============================================================================================

def test_b6_concurrent_reconciliation_and_sweeper_leave_single_executable_path(db: Session, tenant, admin_user):
    """
    Dvě SKUTEČNĚ samostatné DB session (SessionLocal) ve dvou threadech,
    synchronizované přes threading.Barrier — jeden thread spouští sweeper
    (`recover_stale_retrying_items`), druhý reconciliation
    (`reconcile_device_after_recovery`) pro STEJNÉ zařízení. PASS kritérium:
    po doběhnutí obou nesmí pro zařízení existovat víc než JEDNA "executable"
    update cesta (QUEUED/PROCESSING item, nebo RETRYING item s next_retry_at
    v rámci grace okna).
    """
    import threading

    from app.db.session import SessionLocal

    _, device = _make_device_with_product(db, tenant, 50.0, suffix="b6")
    device_id = device.id
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)

        errors: list = []
        barrier = threading.Barrier(2)

        def sweeper_worker() -> None:
            session = SessionLocal()
            try:
                barrier.wait(timeout=5)
                recover_stale_retrying_items(session, now=now)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                session.close()

        def reconciliation_worker() -> None:
            session = SessionLocal()
            try:
                dev = session.get(ESLDevice, device_id)
                barrier.wait(timeout=5)
                reconcile_device_after_recovery(session, dev)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                session.close()

        t1 = threading.Thread(target=sweeper_worker)
        t2 = threading.Thread(target=reconciliation_worker)
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)

        assert not errors, f"race thread(y) selhaly: {errors}"

        db.expire_all()
        all_items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device_id).all()
        now2 = datetime.now(timezone.utc)
        executable = [
            i for i in all_items
            if i.status in (JobStatus.QUEUED, JobStatus.PROCESSING)
            or (i.status == JobStatus.RETRYING and (i.next_retry_at is None or i.next_retry_at >= now2 - STALE_RETRY_GRACE))
        ]
        assert len(executable) == 1, (
            f"Očekávána přesně JEDNA executable cesta, nalezeno {len(executable)}: "
            f"{[(i.id, i.status, i.next_retry_at) for i in all_items]}"
        )
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_b7_reconciliation_wins_lock_first_sweeper_does_not_reactivate(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="b7")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)

        # "reconciliation wins first": zavoláme ji PŘED sweeperem. Vytvoří
        # nový job (jen QUEUED, NEZPRACOVANÝ — stejně jako `poll_device_states`
        # dělá odděleně, viz `reconcile_device_after_recovery` docstring).
        new_job = reconcile_device_after_recovery(db, device)
        assert new_job is not None and new_job.id != job.id

        result = recover_stale_retrying_items(db, now=now)
        assert result["items_superseded"] == 1
        assert result["items_recovered"] == 0

        db.refresh(item)
        assert item.status == JobStatus.CANCELLED
        assert item.attempts == 1  # beze změny — žádná execution

        new_item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == new_job.id).one()
        assert new_item.status == JobStatus.QUEUED  # jediná zbývající executable cesta
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_b8_sweeper_wins_lock_first_reconciliation_does_not_create_second_job(db: Session, tenant, admin_user):
    _, device = _make_device_with_product(db, tenant, 50.0, suffix="b8")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)

        result = recover_stale_retrying_items(db, now=now)  # sweeper první
        assert result["items_recovered"] == 1
        db.refresh(item)
        assert item.status == JobStatus.RETRYING
        assert item.next_retry_at > now  # čerstvě naplánováno -> zase "pending"

        db.refresh(device)
        new_job = reconcile_device_after_recovery(db, device)
        assert new_job is None  # has_pending_update_job vidí OBNOVENÝ item -> žádný druhý job
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_b9_two_concurrent_sweepers_recover_stale_item_only_once(db: Session, tenant, admin_user):
    """Dvě SKUTEČNĚ samostatné DB session (SessionLocal) ve dvou threadech,
    synchronizované přes threading.Barrier, aby obě volání
    `recover_stale_retrying_items()` opravdu závodila o stejný řádek."""
    import threading

    from app.db.session import SessionLocal

    _, device = _make_device_with_product(db, tenant, 50.0, suffix="b9")
    try:
        job, item = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item, now=now)
        item_id = item.id

        results: list = []
        errors: list = []
        barrier = threading.Barrier(2)

        def worker() -> None:
            session = SessionLocal()
            try:
                barrier.wait(timeout=5)
                results.append(recover_stale_retrying_items(session, now=now))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                session.close()

        t1 = threading.Thread(target=worker)
        t2 = threading.Thread(target=worker)
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)

        assert not errors, f"Sweeper thread(y) selhaly: {errors}"
        assert len(results) == 2

        total_recovered = sum(r["items_recovered"] for r in results)
        total_failed = sum(r["items_finalized_failed"] for r in results)
        # Přesně JEDNA ze dvou souběžných transakcí smí item skutečně zotavit —
        # druhá po získání zámku uvidí už posunuté next_retry_at a je no-op.
        assert total_recovered + total_failed == 1

        db.expire_all()
        fresh_item = db.get(ESLUpdateJobItem, item_id)
        assert fresh_item.attempts == 1  # sweeper NIKDY neinkrementuje attempts, ani při souběhu
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


def test_b10_other_device_and_tenant_not_blocked_by_race_handling(db: Session, tenant, admin_user):
    """Nad rámec `test_recovery_of_one_device_does_not_affect_another` (attempts
    izolace) — ověřuje, že samotné supersede/race-handling zpracování jednoho
    zařízení (B7 scénář) nijak neovlivní JINÉ, nesouvisející zařízení stejného
    tenantu, jehož stale item se normálně recoverne."""
    _, device_race = _make_device_with_product(db, tenant, 30.0, suffix="b10race")
    _, device_plain = _make_device_with_product(db, tenant, 40.0, suffix="b10plain")
    try:
        job_race, item_race = _induce_retrying(db, tenant, admin_user, device_race)
        job_plain, item_plain = _induce_retrying(db, tenant, admin_user, device_plain)

        now = datetime.now(timezone.utc)
        _stale_ify(db, item_race, now=now)
        _stale_ify(db, item_plain, now=now)

        # device_race: reconciliation vytvoří nový job PŘED sweeperem (B7 scénář).
        new_job = reconcile_device_after_recovery(db, device_race)
        assert new_job is not None

        result = recover_stale_retrying_items(db, now=now)

        assert result["items_superseded"] == 1  # jen device_race
        assert result["items_recovered"] == 1   # jen device_plain

        db.refresh(item_race)
        db.refresh(item_plain)
        assert item_race.status == JobStatus.CANCELLED
        assert item_plain.status == JobStatus.RETRYING and item_plain.attempts == 1
    finally:
        get_adapter("simulator").clear_failure_injection(device_race.hardware_id)
        get_adapter("simulator").clear_failure_injection(device_plain.hardware_id)


# --- PROMO-2 reconciliation není blokovaný uměle stale RETRYING jobem ---------------------

def test_promo2_reconciliation_not_blocked_by_stale_retrying_job(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, 100.0, suffix="12")
    try:
        # Nejdřív zařízení dostane cenu 100.0 (base) přes běžný update.
        job0 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job0, user_id=admin_user.id)
        db.refresh(device)
        assert device.desired_price == 100.0

        # Teď vytvoříme STALE RETRYING job pro TOTÉŽ zařízení (simuluje ztracenou
        # retry zprávu z dřívějšího neúspěšného pokusu) — pod starou (job-status)
        # definicí by tohle navždy blokovalo reconciliaci.
        job1, item1 = _induce_retrying(db, tenant, admin_user, device)
        now = datetime.now(timezone.utc)
        _stale_ify(db, item1, now=now)
        get_adapter("simulator").clear_failure_injection(device.hardware_id)  # promo update už uspěje

        # Aktivní promoce mění cílovou cenu -> drift oproti device.desired_price.
        promo = Promotion(
            tenant_id=tenant.id, product_id=product.id, promo_price=80.0,
            starts_at=now - timedelta(days=1), ends_at=now + timedelta(days=1), is_active=True,
        )
        db.add(promo)
        db.commit()

        result = reconcile_promotion_prices(db, now=now, tenant_id=tenant.id)

        assert result["skipped_pending"] == 0
        assert result["devices_updated"] == 1
        db.refresh(device)
        assert device.desired_price == 80.0
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)


@pytest.fixture(autouse=True)
def _isolate_global_sweeper():
    """
    8A-2B-8 (oprava flaky testu): `recover_stale_retrying_items` prochází CELOU test DB a testy tohoto souboru
    tvrdí přesné globální počty. Položky RETRYING, které tu nechaly dřívější testy (i z jiných souborů), mohly
    mezi dvěma voláními sweeperu zestárnout za STALE_RETRY_GRACE a počet posunout — podle toho, jak dlouho sada
    běžela. Každý test proto začíná bez cizích RETRYING položek; vlastní si zakládá až v těle testu.
    """
    from sqlalchemy import text as _text

    from app.db.session import SessionLocal as _SessionLocal

    with _SessionLocal() as session:
        session.execute(_text("UPDATE esl_update_job_items SET status = 'CANCELLED', next_retry_at = NULL WHERE status = 'RETRYING'"))
        session.commit()
    yield
