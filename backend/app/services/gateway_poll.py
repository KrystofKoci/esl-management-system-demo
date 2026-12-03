"""
8A-SCALE-1G: poll velkých sítí — po bránách (ADR 8A-SCALE-1G/1–2).

    plán průchodu (JEDEN dotaz: skupiny tenant × connection × prodejna × gateway, pořadí podle hashe gateway)
      -> vlny rozložené do POLL_SPREAD_SECONDS (průchod nevytvoří špičku proti dispatcheru)
      -> na gateway: zařízení JEDNÍM čtením -> konec transakce -> JEDNO hromadné čtení adaptéru (query_gateway)
         -> porovnání otisků HROMADNĚ v SQL po částech <= POLL_SQL_CHUNK řádků
         -> zařízení beze změny vyřídí tentýž příkaz (telemetrie jen když se změnila / zestárla),
            zařízení se změnou (obsah, stav, baterie, incident) jdou dosavadní cestou po zařízení (`poll_one_device`)

Žádná transakce není otevřená během I/O adaptéru (`GatewayIO` to hlídá) ani během prodloužení overlap locku (Redis).
Počet SQL příkazů na gateway je v ustáleném stavu konstantní: načtení zařízení + jeden příkaz na část + commit
(doloženo testem). Adaptér bez hromadného čtení (`supports_gateway_query`) a zařízení bez gateway jdou cestou po
zařízení. Gateway jedné vlny se čtou souběžně (POLL_GATEWAY_CONCURRENCY vláken, každá gateway vlastní spojení a
session; snímek topologie se načte jednou na průchod a vlákna ho jen čtou).

Zařízení „bez odezvy beze změny“ (INERTNÍ) = adaptér o něm nic neví (žádný obsah, výsledek není CONFIRMED — typicky
DEVICE_NOT_FOUND u cenovky, která ještě nedostala první obsah) a řádek už nese přesně to, co by z takového výsledku
zapsala cesta po zařízení (stav, telemetrie, sync UNKNOWN, žádný incident ani offline backoff k vyřešení). Cesta po
zařízení by u něj nic nezměnila (zamkla by řádek a vrátila transakci) — hromadná cesta ho jen započítá.

Zařízení „beze změny“ (KLIDNÉ) = přesně ta, u kterých by cesta po zařízení změnila jen telemetrii a čas potvrzení:
online a online hlášené, IN_SYNC a hlášený otisk == desired == confirmed, úroveň potvrzení beze změny, výsledek není
zastaralý (desired_version), cena a chyba v pořádku, baterie nad mezí zotavení a žádný otevřený incident zařízení.
Vše ostatní (i zařízení, které právě drží operace — SKIP LOCKED) rozhoduje `apply_device_observation` jako dřív.
"""
from __future__ import annotations

import hashlib
import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection
from sqlalchemy.orm import load_only
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.types import DateTime, Integer, String

from app.core.config import settings
from app.core.sql_gap_trace import task_context
from app.db.session import SessionLocal, engine
from app.hardware.compat import (
    HardwareConfigurationError, is_configuration_block, prefetch_provider_connections, prepare_gateway_io,
    share_topology_cache,
)
from app.hardware.contracts import OutcomeClass
from app.hardware.operations import ROUTE_SCOPES, connectivity_scope_of
from app.hardware.device_lifecycle import DeviceLifecycle
from app.models.esl import ESLDevice, ESLStatus
from app.services import gateway_health_service as gateway_health
from app.services import store_mode_lookup

logger = logging.getLogger(__name__)
_NIL = uuid.UUID(int=0)
POLL_TASK = "app.worker.poll_device_states"

# Skupiny průchodu: zařízení se seskupí podle trasy; pořadí podle hashe gateway = stabilní „jitter“ napříč průchody.
# 8A-SCALE-2F (ADR 8A-SCALE-2F/4): po částech prodejen (index store_id), každá část ve vlastní krátké transakci — jeden
# GROUP BY přes všech 250 000 zařízení trval pod zátěží 1,7–2,0 s. Pořadí (hash gateway) se skládá v Pythonu.
_PLAN_STORES = text("SELECT id FROM stores ORDER BY id")
_PLAN_COLUMNS = """
SELECT d.tenant_id, d.provider_connection_id, d.store_id, d.gateway_id, count(*) AS devices
FROM esl_devices d JOIN tenants t ON t.id = d.tenant_id AND t.is_active
WHERE d.lifecycle_status <> :retired AND {scope}
GROUP BY 1, 2, 3, 4
"""
_PLAN = text(_PLAN_COLUMNS.format(scope="d.store_id = ANY(:stores)")).bindparams(
    bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))))
_PLAN_STORELESS = text(_PLAN_COLUMNS.format(scope="d.store_id IS NULL"))
_PLAN_STORES_CHUNK = 10
# 8A-SCALE-2F (ADR 2F/16): sloupce zařízení, které hromadný poll gateway čte (raiseload: jiný atribut = chyba v testu,
# ne tichý dotaz na zařízení).
_GATEWAY_DEVICE_COLUMNS = (
    ESLDevice.id, ESLDevice.tenant_id, ESLDevice.provider_connection_id, ESLDevice.store_id, ESLDevice.gateway_id,
    ESLDevice.hardware_id, ESLDevice.external_device_id, ESLDevice.desired_version, ESLDevice.display_width,
    ESLDevice.display_height, ESLDevice.display_colors,
)

# Hromadné porovnání jedné části (<= POLL_SQL_CHUNK zařízení): KLIDNÁ zařízení zamkne (SKIP LOCKED — nikdy nečeká na
# operaci) a zapíše jen ta, kterým se změnila telemetrie nebo jim zestárl čas pozorování. Zámek znovu ověří
# podmínky klidu nad čerstvou verzí řádku (EvalPlanQual), takže souběžně změněné zařízení se nepřepíše.
_QUIET = """
    d.status = 'ONLINE' AND o.device_status = 'ONLINE'
    AND o.fingerprint = d.desired_fingerprint AND o.fingerprint = d.confirmed_fingerprint
    AND d.display_sync_state = 'IN_SYNC' AND d.sync_status = 'IN_SYNC' AND d.confirmation_level = o.level
    AND COALESCE(d.desired_version, 0) = o.desired_version
    AND d.actual_price IS NOT DISTINCT FROM d.desired_price AND d.last_error IS NULL
    AND o.battery IS NOT NULL AND o.battery >= :recovery
    AND NOT EXISTS (SELECT 1 FROM system_events e WHERE e.tenant_id = d.tenant_id AND e.entity_type = 'ESLDevice'
                    AND e.entity_id = d.id::text AND e.event_type = ANY(:incident_types) AND e.is_resolved = false)
"""
_TOUCH = """(d.battery_percentage IS DISTINCT FROM o.battery OR d.signal_strength IS DISTINCT FROM o.signal
             OR d.last_seen IS NULL OR d.last_seen < :refresh_before OR d.confirmed_at < :refresh_before)"""
_BULK = text(f"""
WITH o AS (
    SELECT * FROM unnest(CAST(:ids AS uuid[]), :versions, :fingerprints, :levels, :statuses, :batteries, :signals, :seen)
        AS o(id, desired_version, fingerprint, level, device_status, battery, signal, last_seen)
),
cls AS (
    SELECT d.id, ({_QUIET}) AS quiet, ({_TOUCH}) AS touch FROM o JOIN esl_devices d ON d.id = o.id
),
locked AS (
    SELECT d.id FROM esl_devices d JOIN o ON o.id = d.id
    WHERE d.id IN (SELECT id FROM cls WHERE quiet AND touch) AND {_QUIET}
    FOR NO KEY UPDATE OF d SKIP LOCKED
),
written AS (
    UPDATE esl_devices d SET battery_percentage = o.battery, signal_strength = o.signal,
           last_seen = COALESCE(o.last_seen, :now), confirmed_at = :now, updated_at = :now
    FROM o, locked l WHERE d.id = l.id AND o.id = l.id
    RETURNING d.id
)
SELECT cls.id, cls.quiet, cls.touch, cls.id IN (SELECT id FROM written) AS written FROM cls
""").bindparams(
    bindparam("ids", type_=ARRAY(String)), bindparam("versions", type_=ARRAY(Integer)),
    bindparam("fingerprints", type_=ARRAY(String)), bindparam("levels", type_=ARRAY(String)),
    bindparam("statuses", type_=ARRAY(String)), bindparam("batteries", type_=ARRAY(Integer)),
    bindparam("signals", type_=ARRAY(Integer)), bindparam("seen", type_=ARRAY(DateTime(timezone=True))),
    bindparam("incident_types", type_=ARRAY(String)), bindparam("now", type_=DateTime(timezone=True)),
    bindparam("refresh_before", type_=DateTime(timezone=True)), bindparam("recovery", type_=Integer),
)

# INERTNÍ zařízení jedné části (viz hlavička): jen čtení, nic se nezapisuje. Podmínky = přesně stav, který by cesta po
# zařízení z výsledku bez obsahu zapsala (apply_device_observation + apply_offline_state + apply_battery_state), takže
# by u něj nic nezměnila; vše ostatní jde cestou po zařízení.
_INERT = text("""
SELECT d.id FROM unnest(CAST(:ids AS uuid[]), :statuses, :signals) AS o(id, device_status, signal)
JOIN esl_devices d ON d.id = o.id
WHERE d.status::text = o.device_status AND d.battery_percentage IS NULL AND d.signal_strength IS NOT DISTINCT FROM o.signal
  AND d.sync_status::text = 'UNKNOWN' AND d.display_sync_state <> 'IN_SYNC'
  AND d.delivery_backoff_reason IS DISTINCT FROM :offline_reason
  AND NOT EXISTS (SELECT 1 FROM system_events e WHERE e.tenant_id = d.tenant_id AND e.entity_type = 'ESLDevice'
                  AND e.entity_id = d.id::text AND e.event_type = 'ESL_OFFLINE' AND e.is_resolved = false)
""").bindparams(
    bindparam("ids", type_=ARRAY(String)), bindparam("statuses", type_=ARRAY(String)),
    bindparam("signals", type_=ARRAY(Integer)),
)


@dataclass(frozen=True, slots=True)
class PollGroup:
    tenant_id: uuid.UUID
    connection_id: uuid.UUID | None
    store_id: uuid.UUID | None
    gateway_id: uuid.UUID | None
    devices: int


def _plan_order(group: PollGroup) -> tuple:
    """Pořadí plánu = dřívější `ORDER BY md5(COALESCE(gateway_id::text, tenant_id::text)), tenant, connection, store`
    (uuid::text = str(UUID), NULL za hodnotami jako v PostgreSQL)."""
    anchor = group.gateway_id or group.tenant_id
    # MD5 jen jako rozprostření pořadí (shoda s dřívějším ORDER BY md5 v SQL), ne bezpečnost.
    return (hashlib.md5(str(anchor).encode(), usedforsecurity=False).hexdigest(), group.tenant_id,
            group.connection_id is None, group.connection_id or _NIL, group.store_id is None, group.store_id or _NIL)


def plan(db) -> list[PollGroup]:
    retired = DeviceLifecycle.RETIRED.value
    stores = [row[0] for row in db.execute(_PLAN_STORES)]
    db.rollback()
    groups = [PollGroup(*row) for row in db.execute(_PLAN_STORELESS, {"retired": retired})]
    db.rollback()
    for start in range(0, len(stores), _PLAN_STORES_CHUNK):
        groups.extend(PollGroup(*row) for row in db.execute(
            _PLAN, {"retired": retired, "stores": stores[start:start + _PLAN_STORES_CHUNK]}))
        db.rollback()
    return sorted(groups, key=_plan_order)


def waves(groups: list[PollGroup], count: int) -> list[list[PollGroup]]:
    """Rozdělí skupiny (v pořadí plánu) do `count` vln s přibližně stejným počtem zařízení."""
    total = sum(g.devices for g in groups) or 1
    out: list[list[PollGroup]] = [[] for _ in range(max(1, count))]
    done = 0
    for group in groups:
        out[min(len(out) - 1, int(done * len(out) / total))].append(group)
        done += group.devices
    return [wave for wave in out if wave]


class _LockLost(Exception):
    pass


@dataclass(frozen=True, slots=True)
class _PollPaths:
    """Cesta po zařízení (`one`) a po částech pro zařízení s výsledkem hromadného dotazu (`observed`, volitelná)."""
    one: object
    observed: object = None

    def __call__(self, *args, **kwargs):
        return self.one(*args, **kwargs)


class _LockKeeper:
    """Overlap lock tasku se prodlužuje po každých `batch` zpracovaných zařízeních (jako dřív po dávce pollu) a během
    čekání mezi vlnami; ztracený lock = konec průchodu."""

    def __init__(self, lock, batch: int):
        self.lock, self.batch, self.since = lock, max(1, batch), 0
        self.guard = threading.Lock()          # vlákna souběžných gateway sdílejí jeden lock tasku

    def before(self, devices: int = 1) -> None:
        with self.guard:
            if self.since >= self.batch:
                if not self.lock.extend():
                    raise _LockLost()
                self.since = 0
            self.since += devices

    def extend(self) -> None:
        with self.guard:
            if not self.lock.extend():
                raise _LockLost()
            self.since = 0


def run_pass(result: dict, lock, *, poll_device, poll_observed=None, spread: float | None = None, batch: int = 200,
             clock=time.monotonic, sleep=time.sleep) -> dict:
    """
    Jeden průchod pollu po bránách. `poll_device(db, tenant_id, device_id, result, *, prepared, gateway_id, routes,
    observed=None)` = cesta po zařízení (app.worker.poll_one_device). `poll_observed(db, tenant_id, items, result, *,
    gateway_id)` = zařízení s výsledkem hromadného dotazu, která porovnání neuzavřelo, po částech
    (app.worker.poll_observed_devices); None = po jednom přes `poll_device`. `lock` = overlap lock tasku (prodlužuje se
    po každých `batch` zařízeních; ztracený lock = konec průchodu). Vrací `result` doplněný o počítadla.
    """
    poll_device = _PollPaths(poll_device, poll_observed)
    try:
        return _run_pass(result, _LockKeeper(lock, batch), poll_device, spread, clock, sleep)
    except _LockLost:
        return _lock_lost(result)


def _run_pass(result: dict, keeper: "_LockKeeper", poll_device, spread, clock, sleep) -> dict:
    for key in ("devices_checked", "skipped_connectivity", "skipped_store_mode", "gateway_observations", "gateways",
                "bulk_calls", "bulk_quiet", "bulk_written", "per_device", "skipped_locked", "errors"):
        result.setdefault(key, 0)
    started = clock()
    db = SessionLocal()
    try:
        groups = plan(db)
        blocked = gateway_health.blocked_routes(db)
        non_live = store_mode_lookup.load_non_live(db)
        # Snímek topologie všech tenantů průchodu JEDNOU (dva dotazy); gateway ho převezmou, vlákna ho jen čtou.
        prefetch_provider_connections(db, {g.tenant_id for g in groups})
        topology = share_topology_cache(db)
        db.rollback()
    finally:
        db.close()
    result["tenants_checked"] = len({g.tenant_id for g in groups})
    plan_waves = waves(groups, settings.POLL_WAVES)
    spread = settings.POLL_SPREAD_SECONDS if spread is None else spread
    # Vlákno = spojení z poolu procesu; souběžnost nikdy nevyčerpá pool (jedno spojení zůstává volné).
    workers = max(1, min(settings.POLL_GATEWAY_CONCURRENCY, settings.DB_POOL_SIZE + settings.DB_MAX_OVERFLOW - 1))
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="poll-gw") if workers > 1 else None
    try:
        for index, wave in enumerate(plan_waves):
            due = started + spread * index / len(plan_waves)
            while clock() < due:
                keeper.extend()
                sleep(min(5.0, max(0.0, due - clock())))
            routes: dict = {}
            eligible = []
            for group in wave:
                if blocked.covers(group.connection_id, group.store_id, group.gateway_id):
                    result["skipped_connectivity"] += group.devices
                elif group.store_id in non_live:
                    result["skipped_store_mode"] += group.devices
                else:
                    eligible.append(group)
            if pool is None:
                for group in eligible:
                    topology = _poll_group(group, result, routes, poll_device, keeper, topology=topology)
            else:
                topology = _poll_wave_concurrently(pool, eligible, result, routes, poll_device, keeper, topology)
            if routes:
                db = SessionLocal()
                try:
                    # 8A-2B-8: JEDNO pozorování trasy na gateway a vlnu, bez dalšího I/O.
                    result["gateway_observations"] += gateway_health.record_poll_routes(
                        db, routes, now=datetime.now(timezone.utc))
                finally:
                    db.close()
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)
    result["pass_seconds"] = round(clock() - started, 2)
    return result


def _poll_wave_concurrently(pool, groups: list, result: dict, routes: dict, poll_device, keeper, topology):
    """Gateway jedné vlny souběžně: každá má vlastní počítadla a trasy (sloučí se po vlně), snímek topologie je
    společný. Ztracený overlap lock (`_LockLost`) v kterékoli gateway ukončí průchod jako dřív."""
    def _one(group):
        own_result = {key: 0 for key, value in result.items() if isinstance(value, int)}
        own_routes: dict = {}
        with task_context(POLL_TASK):          # 8A-SCALE-2F: transakce vlákna patří úloze pollu (tracer)
            returned = _poll_group(group, own_result, own_routes, poll_device, keeper, topology=topology)
        return own_result, own_routes, returned

    futures = [pool.submit(_one, group) for group in groups]
    lost = None
    for future in futures:
        try:
            own_result, own_routes, returned = future.result()
        except _LockLost as error:
            lost = error
            continue
        for key, value in own_result.items():
            result[key] = result.get(key, 0) + value
        for gateway_id, value in own_routes.items():
            if value is True:
                routes.setdefault(gateway_id, True)
            else:
                routes[gateway_id] = value
        if returned is not topology:
            topology = returned        # zneplatněný snímek (invalidate_topology_cache) se dál nepředá
    if lost is not None:
        raise lost
    return topology


def _lock_lost(result: dict) -> dict:
    result["errors"] += 1
    result["lock_lost"] = True
    logger.error("poll_device_states_lock_lost", extra={"devices_checked": result["devices_checked"]})
    return result


def _poll_group(group: PollGroup, result: dict, routes: dict, poll_device, keeper: "_LockKeeper", *, topology=None):
    """Jedna gateway (skupina). Vrací snímek topologie session — další skupina průchodu ho převezme (2 dotazy na tenant
    a průchod, ne na gateway)."""
    connection = engine.connect()
    db = SessionLocal(bind=connection)
    topology = share_topology_cache(db, topology)
    try:
        prefetch_provider_connections(db, {group.tenant_id})
        query = db.query(ESLDevice).filter(
            ESLDevice.tenant_id == group.tenant_id, ESLDevice.lifecycle_status != DeviceLifecycle.RETIRED.value)
        for column, value in ((ESLDevice.provider_connection_id, group.connection_id), (ESLDevice.store_id, group.store_id),
                              (ESLDevice.gateway_id, group.gateway_id)):
            query = query.filter(column.is_(None) if value is None else column == value)
        # 8A-SCALE-2F (ADR 2F/16): jen sloupce, které čte příprava I/O (compat.prepare_gateway_io / build_device_target)
        # a snímek níže — plné řádky zařízení byly ~2/3 paměti jedné gateway (4 gateway souběžně).
        devices = query.options(load_only(*_GATEWAY_DEVICE_COLUMNS, raiseload=True)).order_by(ESLDevice.id).all()
        if not devices:
            db.rollback()
            return share_topology_cache(db)
        io = None
        if settings.POLL_GATEWAY_BULK and group.gateway_id is not None:
            try:
                io = prepare_gateway_io(devices)
            except HardwareConfigurationError:
                io = None   # zablokovaná trasa: cesta po zařízení zapíše „nelze potvrdit“ jako dřív
        if io is None:
            _per_device(db, group, [d.id for d in devices], result, routes, poll_device, keeper)
            return share_topology_cache(db)
        result["devices_checked"] += len(devices)
        result["gateways"] += 1
        snapshot = [(d.id, d.hardware_id, d.desired_version or 0) for d in devices]
        # 8A-SCALE-2F (ADR 2F/16): objekty zařízení se uvolní HNED (před I/O): gateway nedrží zařízení a výsledky
        # adaptéru současně. Odpojení před rollbackem — rollback pak nevyrábí expirační stav každého objektu.
        db.expunge_all()
        del devices
        db.rollback()          # konec čtecí transakce — I/O adaptéru ani prodloužení locku (Redis) neběží v ní
        keeper.before(len(snapshot))
        observed_at = datetime.now(timezone.utc)
        results = io.query(fresh=True)
        result["bulk_calls"] += 1
        _apply_bulk(db, group, snapshot, results, observed_at, result, routes, poll_device)
    except _LockLost:
        db.rollback()
        raise
    except Exception:  # noqa: BLE001 — jedna gateway nesmí shodit průchod
        result["errors"] += 1
        logger.exception("poll_gateway_failed", extra={"tenant_id": str(group.tenant_id), "gateway_id": str(group.gateway_id)})
        db.rollback()
    finally:
        db.close()
        connection.close()
    return share_topology_cache(db)   # zneplatněný snímek (invalidate_topology_cache) se dál nepředá


def _per_device(db, group: PollGroup, device_ids: list, result: dict, routes: dict, poll_device, keeper) -> None:
    """Dosavadní cesta po zařízení (adaptér bez hromadného čtení, zařízení bez gateway, zablokovaná trasa)."""
    from app.worker import _prepare_batch_observations

    observations = _prepare_batch_observations(db, device_ids)
    for device_id in device_ids:
        keeper.before()
        result["devices_checked"] += 1
        result["per_device"] += 1
        poll_device(db, group.tenant_id, device_id, result, prepared=observations.get(device_id),
                    gateway_id=group.gateway_id, routes=routes)
        db.expunge_all()


def _apply_bulk(db, group: PollGroup, snapshot: list, results: list, observed_at: datetime, result: dict, routes: dict,
                poll_device) -> None:
    from app.services.esl_update_service import DeviceObservation
    from app.worker import POLL_DEVICE_INCIDENT_TYPES

    candidates, inert, slow = [], [], []
    for (device_id, hardware_id, version), status in zip(snapshot, results):
        scope = connectivity_scope_of(status.outcome_class, status.error_code)
        if scope in ROUTE_SCOPES:
            # Nedostupná TRASA není stav zařízení (8A-2B-8): žádný zápis, výpadek hlásí incident gateway.
            routes[group.gateway_id] = status.error_code
            continue
        if status.outcome_class is not OutcomeClass.UNKNOWN_OUTCOME:
            routes.setdefault(group.gateway_id, True)
        content = status.content
        if (status.outcome_class is OutcomeClass.CONFIRMED and content is not None and content.content_fingerprint
                and not content.pending):
            candidates.append((device_id, hardware_id, version, status))
        elif _inert_candidate(status):
            inert.append((device_id, hardware_id, version, status))
        else:
            slow.append((device_id, hardware_id, version, status))
    _apply_inert(db, inert, slow, result)
    now = datetime.now(timezone.utc)
    refresh_before = now - timedelta(seconds=settings.POLL_REFRESH_UNCHANGED_SECONDS)
    by_id = {str(c[0]): c for c in candidates}
    for start in range(0, len(candidates), settings.POLL_SQL_CHUNK):
        chunk = candidates[start:start + settings.POLL_SQL_CHUNK]
        rows = db.execute(_BULK, {
            "ids": [str(c[0]) for c in chunk], "versions": [c[2] for c in chunk],
            "fingerprints": [c[3].content.content_fingerprint for c in chunk],
            "levels": [c[3].confirmation_level.value for c in chunk],
            "statuses": [c[3].device_status or "UNKNOWN" for c in chunk],
            "batteries": [c[3].battery_percentage for c in chunk], "signals": [c[3].signal_strength for c in chunk],
            "seen": [c[3].last_seen for c in chunk], "incident_types": list(POLL_DEVICE_INCIDENT_TYPES),
            "now": now, "refresh_before": refresh_before, "recovery": settings.LOW_BATTERY_RECOVERY_THRESHOLD,
        }).all()
        db.commit()
        for device_id, quiet, _touch, written in rows:
            if quiet:
                result["bulk_quiet"] += 1
                result["bulk_written"] += bool(written)
            else:
                slow.append(by_id[str(device_id)])
    result["per_device"] += len(slow)
    items = [(device_id, DeviceObservation(device_id, version, observed_at, None, None), hardware_id, status)
             for device_id, hardware_id, version, status in slow]
    observed_path = getattr(poll_device, "observed", None)
    if observed_path is not None and items:
        observed_path(db, group.tenant_id, items, result, gateway_id=group.gateway_id)
        db.expunge_all()
        return
    for device_id, observation, hardware_id, status in items:
        poll_device(db, group.tenant_id, device_id, result, prepared=(observation, hardware_id),
                    gateway_id=group.gateway_id, routes=None, observed=status)
        db.expunge_all()


def _read_outside_transaction(db, statement, params: dict) -> list:
    """
    8A-SCALE-2F (ADR 8A-SCALE-2F/4): jedno čtení BEZ transakce (autocommit) na vlastním spojení vlákna — snímek trvá jen
    po dobu příkazu. Čtyři gateway vlny v jednom procesu soupeří o GIL; mezi koncem příkazu a ROLLBACK vlákno čekalo
    a otevřená čtecí transakce trvala přes 1 s (SCALE-2 běh 2). Spojení se pak vrátí do výchozí izolace (další zápisy
    jdou v transakcích jako dřív). Session bez vlastního spojení (testy): obyčejné čtení + rollback.
    """
    db.rollback()
    bind = db.get_bind()
    if not isinstance(bind, Connection):
        rows = db.execute(statement, params).all()
        db.rollback()
        return rows
    bind.execution_options(isolation_level="AUTOCOMMIT")
    try:
        return bind.execute(statement, params).all()
    finally:
        bind.rollback()
        bind.execution_options(isolation_level=bind.default_isolation_level)


def _inert_candidate(status) -> bool:
    """Výsledek, ze kterého by cesta po zařízení zapsala jen „nic nevím“: bez obsahu, ne CONFIRMED (žádné ověření
    chybějícího důkazu), ne OFFLINE, bez baterie a času pozorování (nic k zápisu ani pro lifecycle baterie)."""
    return (status.content is None and status.outcome_class is not OutcomeClass.CONFIRMED
            and status.device_status != "OFFLINE" and not is_configuration_block(status)
            and status.battery_percentage is None and status.last_seen is None)


def _device_status_of(status) -> str:
    value = status.device_status
    return ESLStatus[value].value if value in ESLStatus.__members__ else ESLStatus.UNKNOWN.value


def _apply_inert(db, inert: list, slow: list, result: dict) -> None:
    """INERTNÍ zařízení (viz hlavička) po částech jedním čtením; co podmínky nesplní, jde cestou po zařízení."""
    from app.services.esl_update_service import DELIVERY_OFFLINE_REASON

    for start in range(0, len(inert), settings.POLL_SQL_CHUNK):
        chunk = inert[start:start + settings.POLL_SQL_CHUNK]
        matched = {row[0] for row in _read_outside_transaction(db, _INERT, {
            "ids": [str(c[0]) for c in chunk], "statuses": [_device_status_of(c[3]) for c in chunk],
            "signals": [c[3].signal_strength for c in chunk], "offline_reason": DELIVERY_OFFLINE_REASON,
        })}
        for item in chunk:
            if item[0] in matched:
                result["bulk_inert"] = result.get("bulk_inert", 0) + 1
            else:
                slow.append(item)
