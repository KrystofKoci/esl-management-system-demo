"""
Notifikační vrstva (spec bod 38). V MVP ukládá události do `SystemEvent`
(zobrazitelné v UI / dotazovatelné API). Doručovací kanály (email, web push,
SMS, Teams, Slack) jsou navrženy jako volitelné `NotificationChannel`
implementace, které se zapojí později bez změny volajícího kódu.

Deduplikace (oprava duplicitních LOW_BATTERY / obdobných událostí):
`emit_event(..., dedupe=True)` před vytvořením nové `SystemEvent` zkontroluje,
zda pro stejnou kombinaci (tenant_id, event_type, entity_type, entity_id) už
neexistuje nevyřešená (is_resolved=False) událost stejného problému. Pokud
ano, nová se nevytváří a vrátí se ta existující — nedochází tak k záplavě
identických záznamů při opakovaném pollingu.

Toto je obecná pojistka proti duplicitám u *nevyřešených* událostí. Pro
LOW_BATTERY a ESL_OFFLINE je navíc zdroj pravdy o "nové epizodě problému"
řešen v `esl_update_service.reconcile_battery_state` / `reconcile_offline_state`
— řádkový zámek na `ESLDevice` + `find_active_event`/`resolve_event` (ne
porovnáním stavu mezi polling cykly bez zámku, což byl původní zdroj
duplicitních eventů při souběžných bězích `poll_device_states`). Tím je
zaručeno, že po skutečném vyřešení incidentu (`resolve_event`) další, opravdu
NOVÁ epizoda stejného problému vytvoří nový event, zatímco trvající problém
duplicitní event nezaloží.
"""
import logging
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.audit import SystemEvent

logger = logging.getLogger(__name__)


class NotificationChannel(ABC):
    @abstractmethod
    def send(self, event: SystemEvent) -> None: ...


_SEVERITY_LOG_LEVELS = {"INFO": logging.INFO, "WARNING": logging.WARNING, "CRITICAL": logging.ERROR}


class LogChannel(NotificationChannel):
    """Výchozí kanál pro MVP — strukturovaný log záznam (OPS-2, dřív print na stdout)."""

    def send(self, event: SystemEvent) -> None:
        logger.log(
            _SEVERITY_LOG_LEVELS.get(event.severity, logging.INFO),
            "notification_event",
            extra={
                "event_type": event.event_type, "severity": event.severity,
                "tenant_id": str(event.tenant_id) if event.tenant_id else None,
                "entity_type": event.entity_type, "entity_id": event.entity_id,
                "system_event_id": str(event.id) if event.id else None,
                "notification_message": event.message,
            },
        )


_CHANNELS: list[NotificationChannel] = [LogChannel()]


def register_channel(channel: NotificationChannel) -> None:
    """Zde se v budoucnu zapojí EmailChannel, SlackChannel, TeamsChannel, SMSChannel..."""
    _CHANNELS.append(channel)


def find_active_event(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    event_type: str,
    entity_type: str,
    entity_id: str,
) -> SystemEvent | None:
    """Vrátí nevyřešenou (is_resolved=False) SystemEvent se stejným klíčem problému,
    pokud existuje. Klíč problému = (tenant_id, event_type, entity_type, entity_id).

    Veřejná (dřív `_find_active_event`) — kromě interního použití v `emit_event`
    (dedupe) ji teď přímo volá i `esl_update_service.reconcile_battery_state` a
    `reconcile_offline_state`, které potřebují zjistit "existuje už aktivní
    incident?" MIMO `emit_event` (aby mohly rozhodnout o hysterezi/resolve, ne
    jen o tom, jestli vytvořit nový event)."""
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.tenant_id == tenant_id,
            SystemEvent.event_type == event_type,
            SystemEvent.entity_type == entity_type,
            SystemEvent.entity_id == entity_id,
            SystemEvent.is_resolved == False,  # noqa: E712
        )
        .first()
    )


def find_active_events(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    entity_type: str,
    entity_id: str,
    event_types: tuple[str, ...],
) -> dict[str, SystemEvent]:
    """PERF-2A: JEDNÍM dotazem totéž, co by vrátilo `find_active_event` pro každý z `event_types`
    (stejný klíč problému, jen is_resolved=False) — {event_type: nevyřešená SystemEvent}.
    Obsluhuje partial index `ix_system_events_active_entity`, takže cena nezávisí na historii
    vyřešených eventů. Při (historicky možných) duplicitních otevřených eventech téhož typu vrací
    nejstarší — `find_active_event` vrací libovolný jeden (`.first()` bez řazení)."""
    rows = (
        db.query(SystemEvent)
        .filter(
            SystemEvent.tenant_id == tenant_id,
            SystemEvent.entity_type == entity_type,
            SystemEvent.entity_id == entity_id,
            SystemEvent.event_type.in_(event_types),
            SystemEvent.is_resolved == False,  # noqa: E712
        )
        .order_by(SystemEvent.timestamp.asc(), SystemEvent.id.asc())
        .all()
    )
    active: dict[str, SystemEvent] = {}
    for row in rows:
        active.setdefault(row.event_type, row)
    return active


def find_active_events_for(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    entity_type: str,
    entity_ids: list[str],
    event_types: tuple[str, ...],
) -> dict[str, dict[str, SystemEvent]]:
    """8A-SCALE-1G: `find_active_events` pro více entit JEDNÍM dotazem — {entity_id: {event_type: event}}, stejné
    pořadí (nejstarší otevřený event daného typu)."""
    if not entity_ids:
        return {}
    rows = (
        db.query(SystemEvent)
        .filter(
            SystemEvent.tenant_id == tenant_id,
            SystemEvent.entity_type == entity_type,
            SystemEvent.entity_id.in_(entity_ids),
            SystemEvent.event_type.in_(event_types),
            SystemEvent.is_resolved == False,  # noqa: E712
        )
        .order_by(SystemEvent.timestamp.asc(), SystemEvent.id.asc())
        .all()
    )
    active: dict[str, dict[str, SystemEvent]] = {}
    for row in rows:
        active.setdefault(row.entity_id, {}).setdefault(row.event_type, row)
    return active


def emit_event(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    event_type: str,
    message: str,
    severity: str = "INFO",
    entity_type: str | None = None,
    entity_id: str | None = None,
    payload: dict | None = None,
    commit: bool = True,
    dedupe: bool = False,
    resolved: bool = False,
) -> SystemEvent:
    """
    Vytvoří novou SystemEvent a rozešle ji registrovaným kanálům.

    Pokud `dedupe=True` a pro stejné (tenant_id, event_type, entity_type, entity_id)
    už existuje nevyřešená událost, nic nového se nevytváří ani neodesílá — vrací se
    rovnou ta existující. Historie vyřešených událostí (audit) tím není nijak
    dotčena — mažou/upravují se pouze budoucí duplicity, ne minulé záznamy.

    `resolved` (default False — zachovává dosavadní chování VŠECH existujících
    volání beze změny) je pro jednorázové recovery/FYI notifikace o JIŽ
    proběhlém zotavení (notify_device_recovered/notify_battery_recovered/
    notify_offline_recovered níže) — ty nepředstavují otevřený incident
    vyžadující lidský zásah, takže vznikají rovnou jako vyřešené. Aktivní
    incidenty (ESL_OFFLINE, LOW_BATTERY, ...) nadále vždy vznikají s
    `resolved=False` (výchozí hodnota, beze změny).
    """
    if dedupe and entity_type is not None and entity_id is not None:
        existing = find_active_event(
            db, tenant_id=tenant_id, event_type=event_type, entity_type=entity_type, entity_id=entity_id
        )
        if existing is not None:
            return existing

    from app.services.notifications import derive_store_id, safe_enqueue

    event = SystemEvent(
        # NOTIFY-2: explicitní id — in-app notifikace na event odkazují ještě před flush.
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        timestamp=datetime.now(timezone.utc),
        event_type=event_type,
        severity=severity,
        entity_type=entity_type,
        entity_id=entity_id,
        # NOTIFY-2: prodejna v okamžiku vzniku (historický scope + SQL filtrování).
        store_id=derive_store_id(db, tenant_id, entity_type, entity_id),
        message=message,
        is_resolved=resolved,
        # RECOVERY-2: event vzniklý rovnou vyřešený (FYI recovery) = auto resolve v okamžiku vzniku.
        resolved_at=datetime.now(timezone.utc) if resolved else None,
        payload=payload,
    )
    db.add(event)
    # NOTIFY-2: nový OTEVŘENÝ incident -> outbox řádky ve STEJNÉ transakci (atomicky
    # s eventem). Dedupe-vrácený existující event (výše) ani FYI event vzniklý rovnou
    # vyřešený notifikace nevytváří — opakovaný polling tak nerozmnožuje notifikace.
    if not resolved:
        safe_enqueue(db, event)
    if commit:
        db.commit()
        db.refresh(event)

    _dispatch_to_channels(event)
    return event


def _dispatch_to_channels(event: SystemEvent) -> None:
    for channel in _CHANNELS:
        try:
            channel.send(event)
        except Exception:  # noqa: BLE001 — doručení notifikace nesmí shodit hlavní tok
            logger.exception(
                "notification_channel_failed",
                extra={
                    "channel": type(channel).__name__, "event_type": event.event_type,
                    "tenant_id": str(event.tenant_id) if event.tenant_id else None,
                    "entity_type": event.entity_type, "entity_id": event.entity_id,
                },
            )


def resolve_event(
    db: Session, event: SystemEvent, *, commit: bool = True, resolved_by: uuid.UUID | None = None,
) -> SystemEvent:
    """
    Označí SystemEvent jako vyřešenou (`is_resolved = True`) a — pouze při
    skutečném přechodu false -> true — zapíše `resolved_at` (+ `resolved_by`).
    Automatický lifecycle (offline/battery/update-failed/price-mismatch/ERP
    recovery) volá bez `resolved_by` (= NULL, systém); ruční resolve přes API
    předává uživatele. Už vyřešený event se nemění (původní metadata zůstávají).
    Volající odpovídá za to, že `event` je ta správná (aktivní) instance.
    """
    if not event.is_resolved:
        event.is_resolved = True
        event.resolved_at = datetime.now(timezone.utc)
        event.resolved_by = resolved_by
    if commit:
        db.commit()
        db.refresh(event)
    return event


def resolve_active_event(
    db: Session, *, tenant_id: uuid.UUID, event_type: str, entity_type: str, entity_id: str,
) -> bool:
    """
    RECOVERY-2: automaticky vyřeší AKTIVNÍ (nevyřešenou) událost s přesným
    klíčem problému (tenant, event_type, entity_type, entity_id), pokud existuje.
    NEKOMITUJE — běží v transakci volajícího. Vrací True, pokud něco vyřešila.
    """
    active = find_active_event(
        db, tenant_id=tenant_id, event_type=event_type, entity_type=entity_type, entity_id=entity_id,
    )
    if active is None:
        return False
    resolve_event(db, active, commit=False)
    return True


# --- pohodlné zkratky pro standardní typy událostí (spec bod 38) ---
# Všechny níže používají dedupe=True: pro stejné trvající zařízení/entitu a stejný
# typ problému nevznikne druhá nevyřešená kopie. U ESL_OFFLINE a LOW_BATTERY je
# navíc zdroj pravdy o "nové epizodě problému" řešen v reconcile_offline_state/
# reconcile_battery_state (viz esl_update_service.py) přes find_active_event +
# resolve_event, takže i po skutečném vyřešení incidentu se u stále trvajícího
# problému nová událost nevytvoří dřív, než skutečně dojde k nové epizodě.

def notify_esl_offline(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, commit: bool = True,
) -> SystemEvent:
    return emit_event(
        db, tenant_id=tenant_id, event_type="ESL_OFFLINE", severity="WARNING",
        entity_type="ESLDevice", entity_id=device_id, message=f"ESL {hardware_id} je offline",
        dedupe=True, commit=commit,
    )


def notify_low_battery(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, percentage: int, commit: bool = True,
) -> SystemEvent:
    return emit_event(
        db, tenant_id=tenant_id, event_type="LOW_BATTERY", severity="WARNING",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"ESL {hardware_id} má nízkou baterii ({percentage} %)",
        payload={"battery_percentage": percentage},
        dedupe=True, commit=commit,
    )


def notify_update_failed(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, error: str, commit: bool = True,
) -> SystemEvent:
    """`commit=False` (8A-2B-6): finalizace hardware operace zapisuje incident ve SVÉ transakci pod
    zámkem zařízení a operace — commit uprostřed by zámky uvolnil dřív, než je výsledek celý zapsaný."""
    return emit_event(
        db, tenant_id=tenant_id, event_type="UPDATE_FAILED", severity="CRITICAL",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"Aktualizace ESL {hardware_id} selhala: {error}",
        dedupe=True, commit=commit,
    )


UPDATE_RETRY_EXHAUSTED = "UPDATE_RETRY_EXHAUSTED"


def _derive_store_id(db, tenant_id, entity_type, entity_id):
    from app.services.notifications import derive_store_id
    return derive_store_id(db, tenant_id, entity_type, entity_id)


def notify_update_retry_exhausted(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str,
    job_id: str, job_item_id: str, attempts: int, max_attempts: int, stage: str, error: str | None,
) -> bool:
    """
    OPS-2: jednoznačný perzistentní signál "automatické retry vyčerpány — item
    je FINÁLNĚ FAILED". Doplňuje (NENAHRAZUJE) existující FAILED item,
    OUT_OF_SYNC, AuditLog ESL_UPDATE_FAILED a SystemEvent UPDATE_FAILED.

    - Volá se VÝHRADNĚ při přechodu itemu do FAILED kvůli attempts >= max_attempts
      (ne pro RETRYING pokus, ne pro FAILED z jiných důvodů — cizí tenant,
      chybějící produkt).
    - Dedupe/idempotence vynucená DB: partial unique index
      `uq_system_events_retry_exhausted_item` na `payload->>'job_item_id'` +
      `INSERT ... ON CONFLICT DO NOTHING` — opakované vyčerpání téhož itemu
      (manuální retry už FAILED itemu, duplicitní Celery doručení, souběžný
      sweeper) nikdy nevytvoří druhý řádek, ani při souběhu dvou transakcí.
    - `is_resolved=True`: nejde o nový otevřený incident (tím zůstává
      UPDATE_FAILED s vlastním lifecycle), ale o neměnný marker terminálního
      přechodu — dashboard "otevřené události" se tím nezdvojí.
    - Nekomituje (běží v transakci volajícího, stejně jako write_audit_log
      commit=False v process_job_item). Vrací True, pokud byl signál nově vytvořen.
    """
    payload = {
        "job_id": job_id, "job_item_id": job_item_id, "attempts": attempts,
        "max_attempts": max_attempts, "stage": stage,
    }
    stmt = (
        pg_insert(SystemEvent)
        .values(
            id=uuid.uuid4(), tenant_id=tenant_id, timestamp=datetime.now(timezone.utc),
            event_type=UPDATE_RETRY_EXHAUSTED, severity="CRITICAL",
            entity_type="ESLDevice", entity_id=device_id,
            store_id=_derive_store_id(db, tenant_id, "ESLDevice", device_id),
            message=f"ESL {hardware_id}: automatické retry vyčerpány ({attempts}/{max_attempts}), aktualizace finálně selhala",
            is_resolved=True, resolved_at=datetime.now(timezone.utc), payload=payload,
        )
        .on_conflict_do_nothing()
        .returning(SystemEvent.id)
    )
    created_id = db.execute(stmt).scalar()
    if created_id is None:
        logger.info(
            "update_retry_exhausted_duplicate_suppressed",
            extra={"tenant_id": str(tenant_id), "device_id": device_id, "job_id": job_id, "job_item_id": job_item_id},
        )
        return False
    logger.error(
        "update_retry_exhausted",
        extra={
            "tenant_id": str(tenant_id), "device_id": device_id, "job_id": job_id, "job_item_id": job_item_id,
            "attempts": attempts, "max_attempts": max_attempts, "stage": stage, "error": error,
            "system_event_id": str(created_id),
        },
    )
    return True


def notify_erp_sync_failed(db: Session, *, tenant_id: uuid.UUID, integration_id: str, error: str) -> SystemEvent:
    return emit_event(
        db, tenant_id=tenant_id, event_type="ERP_SYNC_FAILED", severity="CRITICAL",
        entity_type="Integration", entity_id=integration_id, message=f"ERP synchronizace selhala: {error}",
        dedupe=True,
    )


def notify_price_mismatch(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, desired: float, actual: float,
    commit: bool = False, dedupe: bool = True,
) -> SystemEvent:
    """
    RECOVERY-2: default `commit=False` — volá se z `confirm_device_state`, jehož
    volající (poll_device_states, refresh-status endpoint) commitují sami; dřív
    tu probíhal nečekaný commit uprostřed jejich transakce.
    8A-SCALE-1G: `dedupe=False` jen když volající otevřené incidenty zařízení právě přečetl pod jeho zámkem
    (PRICE_MISMATCH zařízení vzniká jen pod tímto zámkem, takže druhý dotaz by vrátil totéž).
    """
    return emit_event(
        db, tenant_id=tenant_id, event_type="PRICE_MISMATCH", severity="WARNING",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"ESL {hardware_id}: desired {desired} ≠ actual {actual}",
        payload={"desired": desired, "actual": actual},
        dedupe=dedupe, commit=commit,
    )


def notify_device_recovered(db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, price: float | None) -> SystemEvent:
    """
    Automatický resync po návratu zařízení ONLINE (viz
    esl_update_service.reconcile_device_after_recovery / worker.poll_device_states)
    úspěšně doběhl — `actual_price` teď zase odpovídá `desired_price`. INFO
    závažnost (jde o vyřešení problému, ne o nový problém) a BEZ `dedupe=True`
    — na rozdíl od ESL_OFFLINE/LOW_BATTERY/PRICE_MISMATCH tohle není "trvající
    stav", který by se opakovaným pollingem duplikoval, ale jednorázová
    událost KAŽDÉHO úspěšně dokončeného incidentu (auditovatelná historie,
    spec bod: "auditovatelná historie skutečného incidentu").

    `resolved=True`: toto NENÍ otevřený incident vyžadující lidský zásah —
    dřív vznikalo s `is_resolved=False`, takže dashboard "Provozní stav —
    otevřené události" toto FYI oznámení trvale nabízel k ručnímu "Vyřešeno",
    ačkoliv už v okamžiku vzniku popisuje HOTOVOU nápravu. Historie v
    timeline/`GET /api/dashboard/events` (bez `unresolved_only`) zůstává
    nedotčená — řádek dál existuje, jen rovnou jako resolved.
    """
    return emit_event(
        db, tenant_id=tenant_id, event_type="DEVICE_RECOVERED", severity="INFO",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"ESL {hardware_id} se po výpadku automaticky dosynchronizovalo (cena {price})",
        payload={"actual_price": price},
        resolved=True,
    )


def notify_battery_recovered(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, percentage: int, commit: bool = True,
) -> SystemEvent:
    """
    Baterie se zotavila nad RECOVERY threshold (viz
    esl_update_service.reconcile_battery_state) a příslušný LOW_BATTERY
    incident byl právě označen jako vyřešený. INFO závažnost a BEZ
    `dedupe=True` — stejný princip jako `notify_device_recovered` u offline
    recovery: jde o jednorázovou událost KAŽDÉHO vyřešeného incidentu, ne o
    "trvající stav", který by se opakovaným pollingem duplikoval.

    `resolved=True` — stejný důvod jako u `notify_device_recovered`: jde o
    hotovou nápravu, ne o novou otevřenou položku pro dashboard.
    """
    return emit_event(
        db, tenant_id=tenant_id, event_type="BATTERY_RECOVERED", severity="INFO",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"ESL {hardware_id}: baterie se zotavila na {percentage} % — LOW_BATTERY incident vyřešen",
        payload={"battery_percentage": percentage},
        resolved=True, commit=commit,
    )


def notify_offline_recovered(
    db: Session, *, tenant_id: uuid.UUID, device_id: str, hardware_id: str, commit: bool = True,
) -> SystemEvent:
    """
    ESL se vrátilo ONLINE (nebo LOW_BATTERY, ale znovu dosažitelné) po výpadku
    a příslušný ESL_OFFLINE incident byl právě označen jako vyřešený (viz
    esl_update_service.reconcile_offline_state). INFO závažnost a BEZ
    `dedupe=True` — stejný princip jako `notify_device_recovered` /
    `notify_battery_recovered`: jednorázová událost KAŽDÉHO vyřešeného
    incidentu, ne "trvající stav", který by se opakovaným pollingem
    duplikoval. Záměrně nezávislé na `notify_device_recovered` (ten se týká
    výhradně cenové reconciliace) — zařízení, které se vrátí online se
    stejnou (už IN_SYNC) cenou, dostane TOTO oznámení, ale ne to cenové.

    `resolved=True` — stejný důvod jako u `notify_device_recovered`/
    `notify_battery_recovered`.
    """
    return emit_event(
        db, tenant_id=tenant_id, event_type="DEVICE_ONLINE_RECOVERED", severity="INFO",
        entity_type="ESLDevice", entity_id=device_id,
        message=f"ESL {hardware_id} je znovu online — výpadek vyřešen",
        resolved=True, commit=commit,
    )


def notify_gateway_offline(db: Session, *, tenant_id: uuid.UUID, store_id: str, gateway_id: str) -> SystemEvent:
    return emit_event(
        db, tenant_id=tenant_id, event_type="GATEWAY_OFFLINE", severity="CRITICAL",
        entity_type="Store", entity_id=store_id, message=f"Gateway {gateway_id} je offline",
        dedupe=True,
    )
