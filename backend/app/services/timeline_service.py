"""
DEVICE HISTORY / EVENT TIMELINE (troubleshooting view pro jedno ESL zařízení).

ZÁMĚRNĚ NEPŘIDÁVÁ žádný nový audit subsystém ani novou tabulku — timeline se
skládá VÝHRADNĚ ze dvou už existujících zdrojů pravdy, oba už tenant/entity
scoped stejným způsobem (`entity_type="ESLDevice"`, `entity_id=str(device.id)`):

  1) `SystemEvent` (app/models/audit.py, viz app/services/notification_service.py)
     — provozní alerty s lifecyclem (ESL_OFFLINE/DEVICE_ONLINE_RECOVERED,
     LOW_BATTERY/BATTERY_RECOVERED, PRICE_MISMATCH, UPDATE_FAILED,
     DEVICE_RECOVERED). Nese `is_resolved` — resolved eventy se z DB nikdy
     nemažou ani nepřepisují (viz `resolve_event`), takže v timeline zůstávají
     viditelné navždy jako uzavřené incidenty.

  2) `AuditLog` (app/models/audit.py, zapisováno VÝHRADNĚ přes
     `app.services.audit_service.write_audit_log` — append-only, žádný
     endpoint nesmí AuditLog upravovat/mazat) — přesně JEDEN záznam za KAŽDÝ
     pokus o update (`ESL_UPDATE_FAILED`/`ESL_UPDATE_SUCCEEDED`, zapisováno v
     `esl_update_service.process_job_item` PRO KAŽDÉ volání, tedy i pro
     jednotlivé automatické/manuální retry pokusy), plus `ESL_CREATED`/
     `ESL_ASSIGNED`/`ESL_UNASSIGNED`/`ESL_UPDATE_REQUESTED` z API vrstvy
     (app/api/routes/esl.py).

     Aby šlo z AuditLog rekonstruovat i JEDNOTLIVÉ retry pokusy (ne jen finální
     stav ESLUpdateJobItem.attempts), `process_job_item` teď do `details` u
     každého FAILED/SUCCEEDED zápisu přidává `job_id`/`job_item_id`/`attempt`
     (viz claude/device-history-timeline-esl.md pro plnou analýzu, proč tohle
     stačí a proč nový `ESLUpdateAttempt` model NENÍ potřeba). Zápisy vzniklé
     PŘED touto změnou tato pole mít nebudou — `.get()` níže to ošetřuje, staré
     záznamy se v timeline zobrazí bez attempt/job_id, ne že by chyběly úplně.

Timeline je čistě READ — nikdy nic nezapisuje ani neupravuje (append/read
oriented, viz bod 8 zadání): FAILED job zůstává FAILED, resolved event
zůstává resolved, žádná položka se "podle aktuálního stavu" neupravuje.

USER ATTRIBUTION / "KDO PROVEDL ZMĚNU" (viz claude/user-attribution-esl.md):
každá položka teď nese `actor` objekt — {"type": "USER"|"SYSTEM"|"UNKNOWN",
"user_id": str|None, "display_name": str}. ŽÁDNÝ nový sloupec/model:
  - SystemEvent položky jsou VŽDY actor=SYSTEM — SystemEvent se zapisuje
    výhradně ze systémových/background cest (poll_device_states a jeho
    reconcile_* volání), nikdy přímo z akce uživatele, takže odvození je
    bezpečné čistě podle zdroje položky (žádné pole na SystemEvent modelu
    se pro to nemusí přidávat).
  - AuditLog položky: `entry.user_id is not None` => USER, se jménem z
    `entry.user_display_name` (uloženo v okamžiku zápisu, viz
    `audit_service.write_audit_log`), s fallbackem na živý dohled podle
    `user_id` pro STARŠÍ záznamy, které `user_display_name` ještě nemají.

    DŮLEŽITÉ — `entry.user_id is None` SÁM O SOBĚ NEZNAMENÁ SYSTEM: mohl by
    to stejně tak být STARŠÍ záznam, který actor attribution nikdy neukládal
    (a akci přesto mohl provést člověk). Tyto dva případy se NESMÍ zaměnit,
    takže `user_id is None` se rozlišuje dál:
      a) `entry.details["actor_type"] == "SYSTEM"` (explicitní marker, viz
         `audit_service.SYSTEM_ACTOR_DETAILS_KEY`/`SYSTEM_ACTOR_MARKER` —
         nastavuje `write_audit_log(..., system_actor=True)` u volání, která
         SPOLEHLIVĚ vědí, že jde o SYSTEM: `esl_update_service.process_job_item`
         pro `user_id is None` /* automatický retry + AUTO_RECONCILIATION +
         naplánovaná cena, viz jeho docstring */, `reconcile_device_after_recovery`
         a `worker.activate_scheduled_prices`) => SYSTEM.
      b) jinak `entry.source` je jedno z historicky JEDNOZNAČNÝCH systémových
         `source`/`reason` hodnot (`_SYSTEM_SOURCES` níže — nikdy nepoužité
         žádnou lidskou cestou) => SYSTEM. Pokrývá i STARŠÍ záznamy zapsané
         před zavedením markeru výše (`AUTO_RECONCILIATION`, `SYSTEM`,
         `SCHEDULED_PRICE_CHANGE`), beze změny/backfillu dat.
      c) jinak (žádný user_id, žádný marker, žádný jednoznačný source) =>
         UNKNOWN/"Neznámý" — nespolehlivě určeno, NIKDY se tiše nedomýšlí
         SYSTEM. Typicky starší záznam bez zachycené identity, jehož
         `source` je nerozlišitelný od lidské akce (např. automatický retry
         zapsaný PŘED zavedením markeru u jobu s reason="MANUAL").
    A pokud `user_id` JE nastavené, ale jméno se nepodaří dohledat ani
    snapshotem, ani živým dohledem (teoreticky nedosažitelné, protože
    `AuditLog.user_id` má FK na `users.id` a uživatelé se v aplikaci nemažou,
    jen deaktivují — ale ponecháno jako obranná pojistka) => UNKNOWN, nikdy
    pád timeline.

Stránkování/filtrování je záměrně řešeno V PYTHONU, ne jako SQL UNION: pro
JEDNO zařízení jsou obě tabulky řádově desítky až nízké stovky záznamů i po
měsících provozu (MVP rozsah, viz zadání bod 4-5), takže načtení VŠECH
záznamů pro dané zařízení, sloučení a seřazení v Pythonu je jednodušší a
stejně korektní jako DB-side merge dvou heterogenních tabulek. Pokud by
timeline jednoho zařízení časem narostla na tisíce záznamů, prvním krokem by
bylo přesunout filtrování/stránkování do SQL (a případně timeline cachovat) —
mimo rozsah tohoto MVP.
"""
import uuid
from datetime import datetime

from sqlalchemy.orm import Session

from app.models.audit import SystemEvent, AuditLog
from app.services.audit_service import SYSTEM_ACTOR_DETAILS_KEY, SYSTEM_ACTOR_MARKER

MAX_LIMIT = 200
DEFAULT_LIMIT = 50

SOURCE_SYSTEM_EVENT = "SYSTEM_EVENT"
SOURCE_AUDIT_LOG = "AUDIT_LOG"

ACTOR_TYPE_USER = "USER"
ACTOR_TYPE_SYSTEM = "SYSTEM"
ACTOR_TYPE_UNKNOWN = "UNKNOWN"

# Historicky JEDNOZNAČNÉ systémové `source`/`reason` hodnoty — nikdy nebyly a
# nejsou použité žádnou lidskou (routa vždy posílá `user_id`) cestou, viz
# `esl_update_service.reconcile_device_after_recovery` (AUTO_RECONCILIATION)
# a `worker.activate_scheduled_prices` (SYSTEM na PRICE_CHANGED,
# SCHEDULED_PRICE_CHANGE jako job.reason -> `source` na navazujících
# ESL_UPDATE_* zápisech z `process_job_item`). Slouží jako fallback pro
# STARŠÍ záznamy zapsané před zavedením `SYSTEM_ACTOR_DETAILS_KEY` markeru
# níže — NIKDY nerozšiřovat o "MANUAL"/"ASSIGNMENT"/"MANUAL_PRICE_CHANGE":
# ty používají i lidsky iniciované joby, takže by u nich `user_id is None`
# (např. starší automatický retry takového jobu) mohlo znamenat i ztracenou
# atribuci, ne jistotu SYSTEM (viz docstring modulu).
_SYSTEM_SOURCES = frozenset({"AUTO_RECONCILIATION", "SYSTEM", "SCHEDULED_PRICE_CHANGE"})

# SystemEvent nemá (a nepotřebuje) žádné vlastní actor pole — je vždy SYSTEM,
# viz docstring modulu. Konstanta, ne funkce: stejný slovník pro každou
# položku, žádný dotaz navíc.
_ACTOR_SYSTEM: dict = {"type": ACTOR_TYPE_SYSTEM, "user_id": None, "display_name": "SYSTEM"}
_ACTOR_UNKNOWN: dict = {"type": ACTOR_TYPE_UNKNOWN, "user_id": None, "display_name": "Neznámý"}


def _audit_log_actor(entry: AuditLog, name_lookup: dict) -> dict:
    """
    Odvodí actora JEDNOHO AuditLog záznamu. `name_lookup` je předpočítaná
    mapa {user_id: display_name} pro starší záznamy bez uloženého
    `user_display_name` (viz `build_device_timeline` — jeden dávkový dotaz
    na `User` pro celou stránku, ne dotaz na položku).

    `entry.user_id is None` SÁM O SOBĚ NEZNAMENÁ SYSTEM (viz docstring
    modulu) — teprve explicitní marker v `details`, nebo jinak jednoznačný
    `source`, dovolí bezpečně tvrdit SYSTEM; jinak je to UNKNOWN.
    """
    if entry.user_id is not None:
        display_name = entry.user_display_name or name_lookup.get(entry.user_id)
        if not display_name:
            # user_id existuje (FK garantuje, že uživatel opravdu existuje —
            # v aplikaci se uživatelé jen deaktivují, nemažou), ale jméno se
            # nepodařilo zjistit ani ze snapshotu, ani živým dohledem —
            # obranná pojistka, historická položka zůstává viditelná.
            return {"type": ACTOR_TYPE_UNKNOWN, "user_id": str(entry.user_id), "display_name": "Neznámý"}
        return {"type": ACTOR_TYPE_USER, "user_id": str(entry.user_id), "display_name": display_name}

    details = entry.details or {}
    if details.get(SYSTEM_ACTOR_DETAILS_KEY) == SYSTEM_ACTOR_MARKER:
        return _ACTOR_SYSTEM
    if entry.source in _SYSTEM_SOURCES:
        return _ACTOR_SYSTEM

    # Žádný user_id, žádný explicitní marker, žádný jednoznačný source —
    # nespolehlivě určeno (typicky starší záznam bez zachycené identity).
    # NIKDY se to tiše nedomýšlí jako SYSTEM.
    return _ACTOR_UNKNOWN


# --- SystemEvent.event_type -> (title, severity už nese samotný event) -----
_SYSTEM_EVENT_TITLES: dict[str, str] = {
    "ESL_OFFLINE": "Zařízení offline",
    "DEVICE_ONLINE_RECOVERED": "Zařízení je zpět online",
    "LOW_BATTERY": "Nízká baterie",
    "BATTERY_RECOVERED": "Baterie se zotavila",
    "PRICE_MISMATCH": "Neshoda ceny (OUT_OF_SYNC)",
    "UPDATE_FAILED": "Aktualizace selhala",
    "UPDATE_RETRY_EXHAUSTED": "Automatické retry vyčerpány (finální selhání)",
    "DEVICE_RECOVERED": "Automaticky dosynchronizováno",
}

# --- AuditLog.action (+ details.stage, pokud existuje) -> title -------------
_AUDIT_STAGE_TITLES: dict[str, str] = {
    "no_template_available": "Pokus o aktualizaci selhal (chybí šablona)",
    "command_rejected": "Pokus o aktualizaci selhal (odmítnuto zařízením)",
    "unexpected_error": "Pokus o aktualizaci selhal (neočekávaná chyba)",
    "confirmed_by_readback": "Aktualizace úspěšná — potvrzeno (IN_SYNC)",
    "command_accepted_not_yet_confirmed": "Příkaz přijat (čeká na potvrzení)",
    "recovery_after_offline": "Automatická reconciliace zahájena",
}
_AUDIT_ACTION_TITLES: dict[str, str] = {
    "ESL_CREATED": "Zařízení vytvořeno",
    "ESL_ASSIGNED": "Přiřazen produkt",
    "ESL_UNASSIGNED": "Produkt odpojen",
    "ESL_UPDATE_REQUESTED": "Aktualizace vyžádána",
    "ESL_UPDATE_FAILED": "Pokus o aktualizaci selhal",
    "ESL_UPDATE_SUCCEEDED": "Aktualizace úspěšná",
}

# Severita pro AuditLog akce — AuditLog samo severitu nenese (na rozdíl od
# SystemEvent), odvozuje se tady z action/success, aby frontend mohl obě
# zdroje řadit/filtrovat jednotně.
_AUDIT_SEVERITY: dict[str, str] = {
    "ESL_CREATED": "INFO",
    "ESL_ASSIGNED": "INFO",
    "ESL_UNASSIGNED": "INFO",
    "ESL_UPDATE_REQUESTED": "INFO",
    "ESL_UPDATE_FAILED": "CRITICAL",
    "ESL_UPDATE_SUCCEEDED": "INFO",
}


def _system_event_title(event_type: str) -> str:
    return _SYSTEM_EVENT_TITLES.get(event_type, event_type.replace("_", " ").capitalize())


def _audit_title(action: str, details: dict | None) -> str:
    stage = (details or {}).get("stage")
    if stage and stage in _AUDIT_STAGE_TITLES:
        title = _AUDIT_STAGE_TITLES[stage]
    else:
        title = _AUDIT_ACTION_TITLES.get(action, action.replace("_", " ").capitalize())
    attempt = (details or {}).get("attempt")
    if attempt is not None and action in ("ESL_UPDATE_FAILED", "ESL_UPDATE_SUCCEEDED"):
        title = f"{title} (pokus #{attempt})"
    return title


def _audit_message(entry: AuditLog) -> str:
    details = entry.details or {}
    if entry.action.value == "ESL_UPDATE_FAILED":
        return details.get("error") or "Aktualizace selhala"
    if entry.action.value == "ESL_UPDATE_SUCCEEDED":
        price = (entry.new_value or {}).get("confirmed_price") or (entry.new_value or {}).get("desired_price")
        return f"Potvrzená cena: {price}" if price is not None else "Aktualizace zpracována"
    if entry.action.value == "ESL_ASSIGNED":
        return "Zařízení přiřazeno k produktu"
    if entry.action.value == "ESL_UNASSIGNED":
        return "Zařízení odpojeno od produktu"
    if entry.action.value == "ESL_UPDATE_REQUESTED":
        return f"Zdroj: {entry.source}"
    if entry.action.value == "ESL_CREATED":
        return "Zařízení zaregistrováno v systému"
    return entry.action.value


def _system_event_to_item(event: SystemEvent) -> dict:
    return {
        "id": str(event.id),
        "timestamp": event.timestamp,
        "source": SOURCE_SYSTEM_EVENT,
        "type": event.event_type,
        "severity": event.severity,
        "title": _system_event_title(event.event_type),
        "message": event.message,
        "status": None,
        "job_id": None,
        "job_item_id": None,
        "attempt": None,
        # NOTIFY-2: historická značka (UPDATE_RETRY_EXHAUSTED) není incident — nesmí v UI
        # tvrdit „vyřešeno“ jen proto, že vzniká jako resolved marker. Stav nese UPDATE_FAILED.
        "is_resolved": None if event.event_type in _MARKER_EVENT_TYPES else event.is_resolved,
        "actor": _ACTOR_SYSTEM,
    }


_MARKER_EVENT_TYPES = frozenset({"UPDATE_RETRY_EXHAUSTED"})


def _audit_log_to_item(entry: AuditLog, name_lookup: dict) -> dict:
    action = entry.action.value
    details = entry.details or {}
    return {
        "id": str(entry.id),
        "timestamp": entry.timestamp,
        "source": SOURCE_AUDIT_LOG,
        "type": action,
        "severity": _AUDIT_SEVERITY.get(action, "INFO"),
        "title": _audit_title(action, details),
        "message": _audit_message(entry),
        "status": details.get("item_status"),
        "job_id": details.get("job_id"),
        "job_item_id": details.get("job_item_id"),
        "attempt": details.get("attempt"),
        "is_resolved": None,
        "actor": _audit_log_actor(entry, name_lookup),
    }


def build_device_timeline(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    device_id: uuid.UUID,
    limit: int = DEFAULT_LIMIT,
    offset: int = 0,
    source: str | None = None,
    type_filter: str | None = None,
    severity: str | None = None,
) -> dict:
    """
    Sestaví timeline pro JEDNO zařízení ze SystemEvent + AuditLog (viz docstring
    modulu). `tenant_id` MUSÍ pocházet z `CurrentUser.tenant_id` (aktuální
    přihlášený uživatel) — volající (routa) je zodpovědný za to, že zařízení se
    zadaným `device_id` bylo PŘEDEM ověřeno jako patřící tomuto tenantu (stejný
    vzor jako `GET /api/esl/{device_id}`), jinak by out-of-tenant device_id
    jednoduše vrátil prázdnou timeline (bezpečné, ale zbytečně matoucí — 404
    má přijít z routy dřív, viz `get_device`).
    """
    limit = max(1, min(limit, MAX_LIMIT))
    offset = max(0, offset)
    device_id_str = str(device_id)

    items: list[dict] = []

    if source is None or source == SOURCE_SYSTEM_EVENT:
        events_q = db.query(SystemEvent).filter(
            SystemEvent.tenant_id == tenant_id,
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == device_id_str,
        )
        if type_filter:
            events_q = events_q.filter(SystemEvent.event_type == type_filter)
        items.extend(_system_event_to_item(e) for e in events_q.all())

    if source is None or source == SOURCE_AUDIT_LOG:
        audit_q = db.query(AuditLog).filter(
            AuditLog.tenant_id == tenant_id,
            AuditLog.entity_type == "ESLDevice",
            AuditLog.entity_id == device_id_str,
        )
        if type_filter:
            audit_q = audit_q.filter(AuditLog.action == type_filter)
        audit_rows = audit_q.all()

        # USER ATTRIBUTION: dávkový dohled jména pro STARŠÍ záznamy, které
        # user_id mají, ale user_display_name ještě ne (zapsané před touto
        # změnou) — JEDEN dotaz na User pro celou stránku timeline, ne dotaz
        # na položku. Nové záznamy (po této změně) mají user_display_name
        # už uložený přímo v `write_audit_log`, takže sem vůbec nespadnou.
        # `User.tenant_id == tenant_id` navíc garantuje, že se jméno nikdy
        # nedohledá napříč tenanty (bod 8 zadání — tenant isolation).
        missing_ids = {e.user_id for e in audit_rows if e.user_id is not None and not e.user_display_name}
        name_lookup: dict = {}
        if missing_ids:
            from app.models.auth import User

            for uid, full_name, email in (
                db.query(User.id, User.full_name, User.email)
                .filter(User.tenant_id == tenant_id, User.id.in_(missing_ids))
                .all()
            ):
                name_lookup[uid] = full_name or email

        items.extend(_audit_log_to_item(e, name_lookup) for e in audit_rows)

    if severity:
        items = [i for i in items if i["severity"] == severity]

    items.sort(key=lambda i: i["timestamp"], reverse=True)

    total = len(items)
    page = items[offset : offset + limit]

    def _serialize(i: dict) -> dict:
        out = dict(i)
        ts: datetime = out["timestamp"]
        out["timestamp"] = ts.isoformat()
        return out

    return {
        "device_id": device_id_str,
        "limit": limit,
        "offset": offset,
        "total": total,
        "items": [_serialize(i) for i in page],
    }
