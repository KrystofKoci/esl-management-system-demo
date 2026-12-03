"""
8A-2B-8: gateway health, incidenty a řízený reconnect. Politika (čisté funkce) je v app/hardware/health.py.

ZDROJE POZOROVÁNÍ (vše končí v `GatewayObservation` a `apply_observation`):
    probe adaptéru          `evaluate()` — `observe_health()` na úrovni gateway, dávkově, I/O mimo transakci
    výsledek operace        `record_route_outcome()` — z finalizace hardware operace, bez dalšího I/O
    periodický poll         `record_poll_routes()` — jedna agregovaná trasa na gateway a dávku pollu
    ruční zápis             `record_observation()` (testy, ops)

PERZISTENCE: poslední hodnoty a čítače okna na řádku `gateways`; historie JEN přechodů stavu v
`gateway_health_transitions` (hystereze ji drží malou). Surová pozorování se neukládají, do AuditLog nejde nic.

VAZBA NA CIRCUIT: gateway OFFLINE otevře circuit gateway hned (`open_gateway_circuit`); zavřít ho smí jen zkouška
v HALF_OPEN. Po stabilizaci health (-> ONLINE) se jen uspíší termín zkoušky. O odeslání rozhoduje dál výhradně
hardware_circuits — health není druhý blokovací mechanismus.

RECONNECT (po přechodu OFFLINE -> ONLINE, tj. až po stabilizačním okně):
    1) uspíšení zkoušky circuitu  2) rozpracované operace za gateway -> VERIFY_REQUIRED (nikdy slepé odeslání)
    3) po zavření circuitu a uvolnění zaparkované práce: ohraničená delta desired != confirmed -> jeden update
       job (RECONNECT_CATCHUP); slučování cílů dělá HardwareOperation (jedna otevřená SET_DISPLAY na zařízení)
    4) incident se uzavře, až je circuit CLOSED a dohánění hotové

INCIDENTY (SystemEvent, jeden otevřený na rozsah): GATEWAY_OFFLINE, STORE_OFFLINE (zahrnuje gateway prodejny),
PROVIDER_UNAVAILABLE, DEVICE_FAILURE_SURGE, RECONCILIATION_STALLED. Notifikace vzniká jen při otevření.

POŘADÍ ZÁMKŮ: zařízení -> operace -> gateway -> circuit. `evaluate()` proto řádky operací a zařízení nikdy nemění
ve stejné transakci, ve které drží zámek gateway nebo circuitu.
"""
import logging
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, or_, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware.compat import notify_io
from app.hardware.contracts import AdapterContext, DeviceTarget
from app.hardware.dispatch import CircuitScope, RouteSignal, SignalKind, classify_route_signal
from app.hardware.health import (
    GatewayObservation, HealthPolicy, HealthStatus, ObservationSource, Transition, apply_observation, apply_staleness,
    store_health,
)
from app.hardware.operations import WAITING_STATUSES, normalized_failure_of
from app.models.audit import SystemEvent
from app.models.hardware import ESLProviderConnection, Gateway, GatewayHealthTransition
from app.models.hardware_dispatch import HardwareCircuit
from app.services import hardware_circuit_service as circuits
from app.services.notification_service import emit_event, resolve_event

logger = logging.getLogger(__name__)

_UUIDS = ARRAY(PG_UUID(as_uuid=True))
GATEWAY_OFFLINE, STORE_OFFLINE, PROVIDER_UNAVAILABLE = "GATEWAY_OFFLINE", "STORE_OFFLINE", "PROVIDER_UNAVAILABLE"
DEVICE_FAILURE_SURGE, RECONCILIATION_STALLED = "DEVICE_FAILURE_SURGE", "RECONCILIATION_STALLED"
INCIDENT_TYPES = (GATEWAY_OFFLINE, STORE_OFFLINE, PROVIDER_UNAVAILABLE, DEVICE_FAILURE_SURGE, RECONCILIATION_STALLED)
_GATEWAY, _STORE, _PROVIDER = "Gateway", "Store", "ESLProviderConnection"
# `gateways.health_reason` po stabilizaci nese i fázi reconnectu.
_STABILIZED, _CATCHUP_PENDING, _RECONCILED = "STABILIZED", "CATCHUP_PENDING", "RECONCILED"
_SEEN = "gateway_health_seen"
_SIGNAL_REASON_SCOPES = (CircuitScope.GATEWAY, CircuitScope.STORE)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def health_policy() -> HealthPolicy:
    return HealthPolicy(
        heartbeat_seconds=settings.HW_HEALTH_HEARTBEAT_SECONDS, stale_multiplier=settings.HW_HEALTH_STALE_MULTIPLIER,
        offline_failures=settings.HW_HEALTH_OFFLINE_FAILURES, window_seconds=settings.HW_HEALTH_WINDOW_SECONDS,
        degraded_failure_ratio=settings.HW_HEALTH_DEGRADED_FAILURE_RATIO,
        degraded_latency_ms=settings.HW_HEALTH_DEGRADED_LATENCY_MS, stabilize_seconds=settings.HW_HEALTH_STABILIZE_SECONDS,
        stabilize_successes=settings.HW_HEALTH_STABILIZE_SUCCESSES,
    )


def _route(gateway: Gateway) -> circuits.Route:
    return circuits.Route(gateway.tenant_id, gateway.provider_connection_id, gateway.store_id, gateway.id)


# --- zápis pozorování ---------------------------------------------------------------------------------

def _on_transition(db: Session, gateway: Gateway, transition: Transition, observation_source: str, now: datetime, *,
                   commit_clock: bool = False) -> None:
    """Skutečná ZMĚNA stavu: řádek historie + log; OFFLINE proaktivně otevře circuit gateway. Nic dalšího —
    kroky reconnectu, které sahají na operace, dělá `evaluate()` ve vlastní transakci (pořadí zámků)."""
    db.add(GatewayHealthTransition(
        tenant_id=gateway.tenant_id, gateway_id=gateway.id, store_id=gateway.store_id, from_status=transition.from_status,
        to_status=transition.to_status, observed_at=now, reason=transition.reason, source=observation_source[:32],
    ))
    logger.warning("gateway_health_transition", extra={
        "tenant_id": str(gateway.tenant_id), "gateway_id": str(gateway.id), "store_id": str(gateway.store_id),
        "provider_connection_id": str(gateway.provider_connection_id), "health_from": transition.from_status,
        "health_status": transition.to_status, "reason": transition.reason, "source": observation_source,
    })
    if transition.to_status == HealthStatus.OFFLINE.value:
        circuits.open_gateway_circuit(db, _route(gateway), reason=f"GATEWAY_HEALTH_{transition.reason}"[:255], now=now,
                                      commit_clock=commit_clock)


def observe(db: Session, gateway: Gateway, observation: GatewayObservation, *, policy: HealthPolicy | None = None,
            commit_clock: bool = False) -> Transition | None:
    """Pozorování nad ZAMČENÝM řádkem gateway. Necommituje. `commit_clock` = volá se v reálném čase těsně před
    commitem: případné otevření circuitu nese čas zápisu (8A-SCALE-1F), ne čas pozorování."""
    transition = apply_observation(gateway, observation, policy or health_policy())
    if transition is not None:
        _on_transition(db, gateway, transition, observation.source.value, observation.observed_at, commit_clock=commit_clock)
    # Zápis hned: další čtení téhož řádku (populate_existing) nesmí neuložené čítače zahodit (session je bez autoflush).
    db.flush()
    return transition


def record_observation(db: Session, gateway_id: uuid.UUID, observation: GatewayObservation, *,
                       policy: HealthPolicy | None = None, skip_locked: bool = False, commit_clock: bool = False) -> Transition | None:
    """Zamkne řádek gateway a zapíše pozorování (ruční zápis, testy, výsledek operace). Necommituje.

    8A-SCALE-1F (ADR 8A-SCALE-1F/8): zámek je FOR NO KEY UPDATE — health nemění klíč gateway, takže neblokuje FK
    kontroly (zápis pokusu operace s odkazem na gateway bere jen KEY SHARE). `skip_locked` = nekritický zapisovatel
    (poll): drží-li řádek někdo jiný, pozorování se vynechá (přijde další) místo čekání."""
    gateway = (db.query(Gateway).filter(Gateway.id == gateway_id).populate_existing()
               .with_for_update(key_share=True, skip_locked=skip_locked).one_or_none())
    if gateway is None:
        return None
    return observe(db, gateway, observation, policy=policy, commit_clock=commit_clock)


# Úspěch přes gateway, která je čistě ONLINE nebo o které se dosud nic nevědělo (UNKNOWN): JEDEN příkaz bez čtení
# řádku. UNKNOWN -> ONLINE je první úspěšné pozorování (bez hystereze); `became_online` říká, že přechod nastal.
# 8A-SCALE-1F: úspěšné pozorování z finalizace operace je NEKRITICKÝ zápis — nesmí finalizaci (která drží řádek
# zařízení) zdržet. Řádek gateway se proto bere SKIP LOCKED: drží-li ho právě vyhodnocení zdraví nebo jiná
# finalizace, zápis se vynechá (unlocked = 0) a pozorování přinese další úspěch. Stále JEDEN příkaz.
_TOUCH = text("""
WITH free AS (SELECT id FROM gateways WHERE id = :gateway FOR NO KEY UPDATE SKIP LOCKED),
touched AS (
    UPDATE gateways g SET last_seen_at = :now, health_source = 'OPERATION_OUTCOME', health_ok_streak = g.health_ok_streak + 1,
           health_ok_since = COALESCE(g.health_ok_since, :now),
           health_changed_at = CASE WHEN g.health_status = 'UNKNOWN' THEN :now ELSE g.health_changed_at END,
           health_reason = CASE WHEN g.health_status = 'UNKNOWN' THEN 'REACHABLE' ELSE g.health_reason END,
           health_status = 'ONLINE'
    FROM free WHERE g.id = free.id AND g.health_status IN ('ONLINE', 'UNKNOWN') AND g.health_fail_streak = 0
    RETURNING g.tenant_id, g.store_id, (g.health_changed_at = :now) AS became_online
)
SELECT (SELECT count(*) FROM free) AS unlocked, t.tenant_id, t.store_id, t.became_online
FROM (SELECT 1) one LEFT JOIN touched t ON true
""")


def record_route_outcome(db: Session, *, gateway_id: uuid.UUID | None, snapshot, signal: RouteSignal, now: datetime) -> None:
    """
    Výsledek fyzického kroku jako pozorování health — ZDARMA, bez dalšího I/O. Volá finalizace operace pod
    zámkem zařízení a operace (gateway se zamyká až po nich), necommituje.

    Běžná cesta nestojí nic: úspěch přes gateway, která je podle snímku topologie ONLINE a nedávno viděná, se
    nezapisuje; jinak nejvýš JEDEN lehký UPDATE na gateway a session (dávku). Plné vyhodnocení (zámek řádku,
    čítače, případný přechod) jen při selhání trasy nebo u gateway, která není čistě ONLINE.
    """
    if gateway_id is None:
        return
    if signal.kind is SignalKind.SUCCESS:
        seen = db.info.setdefault(_SEEN, set())
        if gateway_id in seen:
            return
        seen.add(gateway_id)
        fresh = now - timedelta(seconds=settings.HW_HEALTH_HEARTBEAT_SECONDS / 2)
        if (snapshot is not None and snapshot.health_status == HealthStatus.ONLINE.value
                and snapshot.last_seen_at is not None and snapshot.last_seen_at >= fresh):
            return
        if snapshot is None or snapshot.health_status in (HealthStatus.ONLINE.value, HealthStatus.UNKNOWN.value, None):
            touched = db.execute(_TOUCH, {"gateway": gateway_id, "now": now}).first()
            if touched.unlocked == 0:
                seen.discard(gateway_id)   # řádek drží někdo jiný: nic se nezapsalo, zkusí to další úspěch
                return
            if touched.tenant_id is not None:
                if touched.became_online:
                    db.execute(GatewayHealthTransition.__table__.insert().values(
                        id=uuid.uuid4(), tenant_id=touched.tenant_id, gateway_id=gateway_id, store_id=touched.store_id,
                        from_status=HealthStatus.UNKNOWN.value, to_status=HealthStatus.ONLINE.value, observed_at=now,
                        reason="REACHABLE", source=ObservationSource.OPERATION_OUTCOME.value))
                return
        # Gateway je DEGRADED / OFFLINE (nebo se od snímku změnila): plné vyhodnocení pod zámkem řádku.
        record_observation(db, gateway_id, GatewayObservation(now, ObservationSource.OPERATION_OUTCOME, True), commit_clock=True)
    elif signal.kind is SignalKind.FAILURE and signal.scope in _SIGNAL_REASON_SCOPES:
        db.info.setdefault(_SEEN, set()).discard(gateway_id)
        record_observation(db, gateway_id, GatewayObservation(
            now, ObservationSource.OPERATION_OUTCOME, False, reason=signal.reason), commit_clock=True)


def record_poll_routes(db: Session, routes: dict, *, now: datetime) -> int:
    """Periodický poll: `routes` = {gateway_id: True (gateway odpověděla) / kód nedostupnosti TRASY}. Jedno
    pozorování na gateway a dávku, bez I/O; dostupnost jednotlivých zařízení sem nepatří. Commituje."""
    fresh, written = now - timedelta(seconds=settings.HW_HEALTH_HEARTBEAT_SECONDS / 2), 0
    for gateway_id, outcome in sorted(routes.items(), key=lambda item: str(item[0])):
        if outcome is True:
            # 8A-SCALE-1F: jen ČTENÍ (dřív prázdný UPDATE, který držel zámek řádku gateway až do commitu dávky pollu).
            if db.execute(select(Gateway.id).where(
                    Gateway.id == gateway_id, Gateway.health_status == HealthStatus.ONLINE.value,
                    Gateway.health_fail_streak == 0, Gateway.last_seen_at >= fresh)).first() is not None:
                continue  # čistě ONLINE a čerstvá: nic k zápisu
            # Poll je nekritický zapisovatel: obsazený řádek přeskočí (SKIP LOCKED), finalizaci operace nezdrží.
            record_observation(db, gateway_id, GatewayObservation(now, ObservationSource.ADAPTER_POLL, True), skip_locked=True)
        else:
            record_observation(db, gateway_id, GatewayObservation(now, ObservationSource.ADAPTER_POLL, False, reason=str(outcome)),
                               skip_locked=True, commit_clock=True)
        written += 1
    db.commit()
    return written


# --- čtení pro poll a API -----------------------------------------------------------------------------

class BlockedRoutes:
    """Trasy, přes které teď nemá smysl nic posílat ani číst (OFFLINE gateway, ne-CLOSED circuit)."""

    def __init__(self, gateways=(), stores=(), providers=()):
        self.gateways, self.stores, self.providers = set(gateways), set(stores), set(providers)

    def covers(self, provider_connection_id, store_id, gateway_id) -> bool:
        return (gateway_id in self.gateways or provider_connection_id in self.providers
                or (provider_connection_id, store_id) in self.stores)


def blocked_routes(db: Session) -> BlockedRoutes:
    """Dva dotazy pro CELÝ běh pollu (žádný dotaz na zařízení ani na gateway)."""
    blocked = BlockedRoutes(gateways=db.execute(
        select(Gateway.id).where(Gateway.health_status == HealthStatus.OFFLINE.value)).scalars().all())
    for row in db.execute(select(HardwareCircuit.scope_type, HardwareCircuit.provider_connection_id, HardwareCircuit.store_id,
                                 HardwareCircuit.gateway_id).where(HardwareCircuit.state != "CLOSED")):
        if row.scope_type == CircuitScope.GATEWAY.value:
            blocked.gateways.add(row.gateway_id)
        elif row.scope_type == CircuitScope.STORE.value:
            blocked.stores.add((row.provider_connection_id, row.store_id))
        else:
            blocked.providers.add(row.provider_connection_id)
    db.rollback()
    return blocked


def store_health_map(db: Session, store_ids) -> dict:
    """Odvozený health prodejen JEDNÍM dotazem (projekce z gateway; neukládá se)."""
    ids = list(store_ids)
    statuses = defaultdict(list)
    if ids:
        for store_id, status in db.execute(select(Gateway.store_id, Gateway.health_status).where(
                Gateway.store_id.in_(ids), Gateway.lifecycle_status == "ACTIVE")):
            statuses[store_id].append(status)
    return {store_id: store_health(statuses.get(store_id, ())) for store_id in ids}


def open_incident_ids(db: Session, tenant_id, entity_type: str, entity_ids) -> dict:
    """{entity_id: id otevřeného incidentu} pro dané entity — jeden dotaz."""
    ids = [str(value) for value in entity_ids]
    if not ids:
        return {}
    rows = db.execute(select(SystemEvent.entity_id, SystemEvent.id).where(
        SystemEvent.tenant_id == tenant_id, SystemEvent.is_resolved.is_(False), SystemEvent.entity_type == entity_type,
        SystemEvent.entity_id.in_(ids), SystemEvent.event_type.in_(INCIDENT_TYPES)).order_by(SystemEvent.timestamp))
    return {entity_id: event_id for entity_id, event_id in rows}


# --- periodické vyhodnocení ---------------------------------------------------------------------------

def _adapter_context(connection: ESLProviderConnection):
    """(adaptér, kontext) pro read-only volání na úrovni connection; None, když to konfigurace nedovoluje."""
    from app.hardware.registry import UnknownAdapterError, get_adapter_v2
    from app.hardware.secrets import SecretResolutionError, get_secret_resolver

    if connection.admin_state != "ENABLED":
        return None
    try:
        adapter = get_adapter_v2(connection.adapter_key)
        credentials = (get_secret_resolver().resolve(connection.credential_ref, tenant_id=connection.tenant_id)
                       if connection.credential_ref else None)
    except (UnknownAdapterError, SecretResolutionError):
        return None
    return adapter, AdapterContext(
        tenant_id=connection.tenant_id, adapter_key=connection.adapter_key, provider_connection_id=connection.id,
        connection_mode=connection.connection_mode, connection_config=connection.config or {}, credentials=credentials,
        correlation_id=f"health-{uuid.uuid4().hex[:12]}",
    )


def _probe_due_gateways(db: Session, now: datetime, policy: HealthPolicy) -> list[tuple[uuid.UUID, GatewayObservation]]:
    """Krok 1: probe gateway, kterým vypršel heartbeat — po connection jedním voláním adaptéru, I/O MIMO transakci."""
    connections = {c.id: c for c in db.query(ESLProviderConnection).filter(ESLProviderConnection.admin_state == "ENABLED")}
    capable = {}
    for connection in connections.values():
        resolved = _adapter_context(connection)
        if resolved is not None and resolved[0].describe().capabilities.supports_health_observation:
            capable[connection.id] = resolved
    due = []
    if capable:
        due = db.execute(
            select(Gateway.id, Gateway.store_id, Gateway.provider_connection_id).where(
                Gateway.lifecycle_status == "ACTIVE", Gateway.provider_connection_id.in_(list(capable)),
                (Gateway.last_heartbeat_at.is_(None)) | (Gateway.last_heartbeat_at <= now - timedelta(seconds=policy.heartbeat_seconds)),
            ).order_by(Gateway.last_heartbeat_at.asc().nulls_first()).limit(settings.HW_HEALTH_PROBE_BATCH)).all()
    db.rollback()
    by_connection = defaultdict(dict)
    for gateway_id, store_id, connection_id in due:
        by_connection[connection_id][gateway_id] = store_id
    observations = []
    for connection_id, stores in by_connection.items():
        adapter, context = capable[connection_id]
        source = ObservationSource.SIMULATOR if context.adapter_key == "simulator" else ObservationSource.ADAPTER_POLL
        try:
            notify_io("observe_health")
            results = adapter.observe_health(context, list(stores), stores=stores)
        except Exception:  # noqa: BLE001 — probe nesmí shodit vyhodnocení; nedostupná CONNECTION není porucha gateway
            logger.exception("gateway_health_probe_failed", extra={"provider_connection_id": str(connection_id)})
            continue
        answered = {result.gateway_id: result for result in results}
        for gateway_id in stores:
            result = answered.get(gateway_id)
            if result is not None and result.error_code == "PROVIDER_UNAVAILABLE":
                continue   # nedostupný provider nevypovídá nic o gateway (hierarchie: connection -> prodejna -> gateway)
            if result is None:
                observations.append((gateway_id, GatewayObservation(now, source, False, reason="PROBE_FAILED", heartbeat=True)))
                continue
            observations.append((gateway_id, GatewayObservation(
                now, source, bool(result.reachable), latency_ms=result.latency_ms, status=result.status, metrics=result.metrics,
                firmware_version=result.firmware_version, reported_capabilities=result.reported_capabilities,
                reason=result.error_code, heartbeat=True,
            )))
    return observations


# 8A-SCALE-1F (ADR 8A-SCALE-1F/8): pozorování z probe se zapisují po částech — jedna transakce nikdy nedrží víc než
# tolik řádků gateway (dřív všechny naráz přes stovky zápisů; o ně se zasekávaly finalizace operací).
# 8A-SCALE-1G: 200 -> 50 — část 200 gateway trvala pod zátěží na 100 000 cenovek přes 1 s (ADR 8A-SCALE-1G/7).
_OBSERVE_CHUNK = 50


def _locked_gateways(db: Session, ids, *, skip_locked: bool = False) -> dict:
    """Řádky gateway pod zámkem FOR NO KEY UPDATE (neblokuje FK kontroly), podle ID. `skip_locked` = řádek, který
    právě drží finalizace operace, se vynechá — jeho pozorování přinese další vyhodnocení."""
    rows = (db.query(Gateway).filter(Gateway.id.in_(list(ids))).order_by(Gateway.id).populate_existing()
            .with_for_update(key_share=True, skip_locked=skip_locked).all() if ids else [])
    return {gateway.id: gateway for gateway in rows}


_INFLIGHT_VERIFY = text("""
UPDATE hardware_operations SET status = 'VERIFY_REQUIRED', next_attempt_at = :now, lease_token = NULL, lease_owner = NULL,
       lease_expires_at = NULL, failure_class = 'UNKNOWN_OUTCOME', failure_code = 'RECONNECT_VERIFY',
       failure_message = 'Operace byla rozpracovaná při výpadku konektivity — skutečný stav je třeba ověřit', updated_at = now()
WHERE id IN (SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND gateway_id = :gateway
             AND status = 'SUBMITTED' AND attempt_count > 0 AND submitted_at < :cutoff
             AND kind IN ('SET_DISPLAY', 'PROVISION', 'DEPROVISION', 'CONFIGURE') FOR UPDATE SKIP LOCKED)
""")
_INFLIGHT_REQUEUE = text("""
UPDATE hardware_operations SET status = 'QUEUED', next_attempt_at = :now, lease_token = NULL, lease_owner = NULL,
       lease_expires_at = NULL, updated_at = now()
WHERE id IN (SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND gateway_id = :gateway
             AND status = 'DISPATCHING' AND updated_at < :cutoff FOR UPDATE SKIP LOCKED)
""")
_DELTA_DEVICES = text("""
SELECT d.id FROM esl_devices d
WHERE d.gateway_id = :gateway AND d.lifecycle_status = 'ACTIVE' AND d.assigned_product_id IS NOT NULL
  AND d.desired_fingerprint IS NOT NULL AND d.display_sync_state <> 'IN_SYNC'
  AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE o.device_id = d.id AND o.kind = 'SET_DISPLAY'
                  AND o.status IN ('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', 'VERIFY_REQUIRED'))
ORDER BY d.id LIMIT :batch
""")


def _reconnect_verify(db: Session, gateway_id, cutoff: datetime, now: datetime) -> int:
    """Reconnect krok 2 (vlastní transakce, žádný zámek gateway): co bylo za gateway rozpracované před obnovou,
    má nejistý výsledek -> VERIFY_REQUIRED (po odeslání) / zpět do fronty (před hranicí). Executor, který by se
    ještě ozval, už lease nedrží a zapíše jen důkaz do svého pokusu."""
    params = {"gateway": gateway_id, "cutoff": cutoff, "now": now}
    count = db.execute(_INFLIGHT_VERIFY, params).rowcount + db.execute(_INFLIGHT_REQUEUE, params).rowcount
    db.commit()
    return count


def _reconnect_catchup(db: Session, gateway_id, tenant_id) -> int:
    """Reconnect krok 3: OHRANIČENÁ delta desired != confirmed za gateway -> jeden update job. Zařízení, které už
    otevřenou SET_DISPLAY operaci má, se nezakládá znovu (cíl si operace sloučila sama)."""
    from app.services.esl_update_service import create_update_job, dispatch_update_jobs

    device_ids = [row[0] for row in db.execute(_DELTA_DEVICES, {"gateway": gateway_id, "batch": settings.HW_RECONNECT_DELTA_BATCH})]
    db.rollback()
    if not device_ids:
        return 0
    job = create_update_job(db, tenant_id=tenant_id, device_ids=device_ids, requested_by=None, reason="RECONNECT_CATCHUP")
    dispatch_update_jobs(db, [job.id])
    return len(device_ids)


_READONLY_PROBE_BATCH = 100   # read-only zkoušek circuitů na jedno vyhodnocení
# Circuit gateway, za kterým dispatcher nemá čím zkoušet (nic zaparkovaného, nic čekajícího s termínem). Obě
# podmínky kopírují částečné indexy ix_hardware_operations_parked / _dispatch — historie operací se nečte.
_IDLE_GATEWAY = text(f"""hardware_circuits.scope_type = 'GATEWAY'
  AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE o.provider_connection_id = hardware_circuits.provider_connection_id
                  AND o.gateway_id = hardware_circuits.gateway_id AND o.status = 'WAITING_CONNECTIVITY' AND o.next_attempt_at IS NULL)
  AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE COALESCE(o.gateway_id, o.store_id, o.tenant_id) = hardware_circuits.gateway_id
                  AND o.next_attempt_at IS NOT NULL AND o.status IN ({", ".join(repr(s) for s in WAITING_STATUSES)}))""")


def _probe_readonly_circuits(db: Session, now: datetime) -> int:
    """
    HALF_OPEN circuit otevřený odmítnutím přihlašovacích údajů (probe_readonly) se zkouší READ-ONLY: health
    probe adaptéru, a když ho adaptér nemá, dotazem (readback) na jedno zařízení rozsahu. Nikdy reálnou operací —
    zkouška nesmí obětovat práci operátora. Výsledek jde stejnou cestou jako výsledek operace
    (`record_route_signal`): úspěch circuit zavře, selhání ho otevře s delším intervalem.
    """
    # Stejně se zkouší circuit GATEWAY, za kterým nečeká žádná operace (typicky otevřený proaktivně z health):
    # dispatcher by neměl čím zkoušet a circuit by zůstal HALF_OPEN navždy.
    rows = (db.query(HardwareCircuit).filter(HardwareCircuit.state == "HALF_OPEN", or_(HardwareCircuit.probe_readonly.is_(True), _IDLE_GATEWAY),
                                             HardwareCircuit.probe_operation_id.is_(None))
            .order_by(HardwareCircuit.opened_at.asc().nulls_first()).limit(_READONLY_PROBE_BATCH).with_for_update(skip_locked=True).all())
    plans = []
    for circuit in rows:
        marker = uuid.uuid4()
        circuit.probe_operation_id = marker
        circuit.probe_expires_at = now + timedelta(seconds=settings.HW_CIRCUIT_PROBE_TIMEOUT_SECONDS)
        connection = db.get(ESLProviderConnection, circuit.provider_connection_id)
        device = db.execute(text(
            "SELECT id, hardware_id, external_device_id, store_id, gateway_id FROM esl_devices WHERE provider_connection_id = :p "
            "AND lifecycle_status = 'ACTIVE' AND (CAST(:g AS uuid) IS NULL OR gateway_id = :g) ORDER BY id LIMIT 1"),
            {"p": circuit.provider_connection_id, "g": circuit.gateway_id}).first()
        plans.append((marker, CircuitScope(circuit.scope_type), circuits.Route(circuit.tenant_id, circuit.provider_connection_id, circuit.store_id, circuit.gateway_id),
                      connection, device))
    db.commit()
    for marker, scope, route, connection, device in plans:
        resolved = _adapter_context(connection) if connection is not None else None
        signal = RouteSignal(SignalKind.NEUTRAL)
        if resolved is not None:
            adapter, context = resolved
            capabilities = adapter.describe().capabilities
            try:
                if capabilities.supports_health_observation:
                    notify_io("observe_health")
                    results = adapter.observe_health(context, [route.gateway_id] if route.gateway_id else [])
                    reachable = all(result.reachable for result in results) if results else True
                    signal = RouteSignal(SignalKind.SUCCESS) if reachable else RouteSignal(
                        SignalKind.FAILURE, scope, reason="HEALTH_PROBE_UNREACHABLE")
                elif capabilities.supports_status_query and device is not None:
                    notify_io("probe_query")
                    result = adapter.query(context, [DeviceTarget(
                        hardware_id=device.hardware_id, device_id=device.id, external_device_id=device.external_device_id,
                        store_id=device.store_id, gateway_id=device.gateway_id)], fresh=True)[0]
                    signal = classify_route_signal(result.outcome_class, result.error_code, result.retry_after)
            except Exception:  # noqa: BLE001 — výjimka uprostřed read-only zkoušky nic nedokazuje
                logger.exception("circuit_readonly_probe_failed", extra={"provider_connection_id": str(route.provider_connection_id)})
        circuits.record_route_signal(db, route, signal, now=_utcnow(), operation_id=marker, known_clean=False)
        db.commit()
        logger.info("circuit_readonly_probe", extra={
            "provider_connection_id": str(route.provider_connection_id), "signal": signal.kind.value, "reason": signal.reason})
    return len(plans)


def evaluate(db: Session, *, now: datetime | None = None, probe: bool = True, policy: HealthPolicy | None = None) -> dict:
    """
    Jedno DÁVKOVÉ vyhodnocení (beat každých HW_HEALTH_EVALUATE_SECONDS; počet dotazů nezávisí na počtu gateway):
    probe -> pozorování -> zastaralost a OPEN circuit -> kroky reconnectu -> read-only zkoušky circuitů -> incidenty.
    Volající předává session bez rozpracované práce.
    """
    real_time = now is None       # běh v reálném čase: otevření circuitu nese čas zápisu (commit_clock)
    now, policy = now or _utcnow(), policy or health_policy()
    result = {"probed": 0, "transitions": 0, "verify_marked": 0, "catchup_devices": 0, "readonly_probes": 0,
              "incidents_opened": 0, "incidents_resolved": 0, "errors": 0}
    if db.in_transaction():
        db.commit()
    observations = _probe_due_gateways(db, now, policy) if probe else []
    result["probed"] = len(observations)

    # --- transakce A: gateway (a circuity) — žádné řádky operací ---
    for start in range(0, len(observations), _OBSERVE_CHUNK):
        chunk = observations[start:start + _OBSERVE_CHUNK]
        gateways = _locked_gateways(db, [gateway_id for gateway_id, _obs in chunk], skip_locked=True)
        for gateway_id, observation in chunk:
            if gateway_id in gateways and observe(db, gateways[gateway_id], observation, policy=policy,
                                                  commit_clock=real_time) is not None:
                result["transitions"] += 1
        if start + _OBSERVE_CHUNK < len(observations):
            db.commit()               # poslední část se commituje se zbytkem transakce A (jako dřív)
    stale = (db.query(Gateway).filter(
        Gateway.health_status.in_((HealthStatus.ONLINE.value, HealthStatus.DEGRADED.value)), Gateway.lifecycle_status == "ACTIVE",
        Gateway.last_seen_at < now - timedelta(seconds=policy.stale_seconds),
        Gateway.last_heartbeat_at >= now - timedelta(seconds=policy.stale_seconds),   # monitor ji opravdu zkoušel
    ).order_by(Gateway.id).limit(settings.HW_HEALTH_PROBE_BATCH).populate_existing().with_for_update(key_share=True).all())
    open_circuits = {row.gateway_id: row.opened_at for row in db.execute(
        select(HardwareCircuit.gateway_id, HardwareCircuit.opened_at).where(
            HardwareCircuit.scope_type == CircuitScope.GATEWAY.value, HardwareCircuit.state == "OPEN"))}
    behind_circuit = _locked_gateways(db, open_circuits)
    for gateway in stale:
        transition = apply_staleness(gateway, policy, now)
        if transition is not None:
            _on_transition(db, gateway, transition, "EVALUATION", now, commit_clock=real_time)
            result["transitions"] += 1
    for gateway in behind_circuit.values():
        opened_at = open_circuits[gateway.id]
        # Novější úspěšné pozorování než otevření circuitu = gateway se vrací; o tom rozhodne stabilizace.
        if gateway.last_seen_at is not None and opened_at is not None and gateway.last_seen_at > opened_at:
            continue
        transition = apply_staleness(gateway, policy, now, circuit_open=True)
        if transition is not None:
            _on_transition(db, gateway, transition, "EVALUATION", now)
            result["transitions"] += 1
    reconnecting = (db.query(Gateway).filter(
        Gateway.health_status.in_((HealthStatus.ONLINE.value, HealthStatus.DEGRADED.value)),
        Gateway.health_reason.in_((_STABILIZED, _CATCHUP_PENDING)),
    ).order_by(Gateway.id).populate_existing().with_for_update(key_share=True).all())
    to_verify, to_catch_up = [], []
    if reconnecting:
        closed = {row.gateway_id for row in db.execute(select(HardwareCircuit.gateway_id).where(
            HardwareCircuit.gateway_id.in_([g.id for g in reconnecting]), HardwareCircuit.scope_type == CircuitScope.GATEWAY.value,
            (HardwareCircuit.state != "CLOSED") | HardwareCircuit.release_pending.is_(True)))}
        for gateway in reconnecting:
            if gateway.health_reason == _STABILIZED:
                # Stabilizační okno uplynulo: zkouška circuitu smí proběhnout hned (zavřít ho umí jen ona).
                db.execute(update(HardwareCircuit).where(
                    HardwareCircuit.gateway_id == gateway.id, HardwareCircuit.scope_type == CircuitScope.GATEWAY.value,
                    HardwareCircuit.state == "OPEN").values(open_until=now).execution_options(synchronize_session=False))
                to_verify.append((gateway.id, gateway.health_ok_since or gateway.health_changed_at or now))
                gateway.health_reason = _CATCHUP_PENDING
            elif gateway.id not in closed:
                to_catch_up.append((gateway.id, gateway.tenant_id))
                gateway.health_reason = _RECONCILED
    db.commit()

    # --- transakce B..: operace a zařízení (bez zámku gateway / circuitu) ---
    for gateway_id, cutoff in to_verify:
        result["verify_marked"] += _reconnect_verify(db, gateway_id, cutoff, now)
    for gateway_id, tenant_id in to_catch_up:
        try:
            result["catchup_devices"] += _reconnect_catchup(db, gateway_id, tenant_id)
        except Exception:  # noqa: BLE001 — jedna gateway nesmí zastavit vyhodnocení; delta se dá spustit znovu ručně
            db.rollback()
            result["errors"] += 1
            logger.exception("gateway_reconnect_catchup_failed", extra={"gateway_id": str(gateway_id)})
    # 8A-2B-11: prodejny vrácené do LIVE — ohraničené dorovnání desired != confirmed stejným update jobem
    # (RECONNECT_CATCHUP) jako po obnově konektivity. Bez rozpracovaného dorovnání jeden levný dotaz.
    try:
        from app.services import store_mode_service
        result["catchup_devices"] += store_mode_service.run_catchup(db, now=now)["devices"]
    except Exception:  # noqa: BLE001 — dorovnání režimu nesmí zastavit vyhodnocení health
        db.rollback()
        result["errors"] += 1
        logger.exception("store_mode_catchup_failed")
    result["readonly_probes"] = _probe_readonly_circuits(db, now)
    opened, resolved = sync_incidents(db, now=now)
    result["incidents_opened"], result["incidents_resolved"] = opened, resolved
    if any(result[key] for key in ("transitions", "verify_marked", "catchup_devices", "readonly_probes", "incidents_opened",
                                   "incidents_resolved", "errors")):
        logger.info("gateway_health_evaluated", extra=result)
    return result


# --- incidenty ----------------------------------------------------------------------------------------

_MESSAGES = {
    GATEWAY_OFFLINE: "Gateway je offline — hardware práce za ní čeká na obnovu konektivity",
    STORE_OFFLINE: "Prodejna je offline (všechny gateway) — hardware práce prodejny čeká na obnovu konektivity",
    PROVIDER_UNAVAILABLE: "Provider connection není dostupná — hardware práce přes ni čeká",
    DEVICE_FAILURE_SURGE: "Hromadné selhání zařízení se stejnou příčinou",
    RECONCILIATION_STALLED: "Dohánění po obnově konektivity nepostupuje",
}
_SEVERITY = {DEVICE_FAILURE_SURGE: "WARNING", RECONCILIATION_STALLED: "WARNING"}


def _surges(db: Session, now: datetime) -> dict:
    """{(entity_type, entity_id): (tenant, store, payload)} — N selhaných operací téže normalizované třídy
    v jednom rozsahu za okno. Jeden agregační dotaz nad částečným indexem (status = 'FAILED')."""
    rows = db.execute(text(
        "SELECT tenant_id, store_id, provider_connection_id, failure_class, failure_code, count(*) AS n FROM hardware_operations "
        "WHERE status = 'FAILED' AND finished_at > :cutoff GROUP BY 1, 2, 3, 4, 5"),
        {"cutoff": now - timedelta(seconds=settings.HW_INCIDENT_SURGE_WINDOW_SECONDS)}).all()
    totals: dict = defaultdict(int)
    for row in rows:
        normalized = normalized_failure_of(row.failure_class, row.failure_code, status="FAILED").value
        scope = (_STORE, str(row.store_id)) if row.store_id is not None else (_PROVIDER, str(row.provider_connection_id))
        totals[(scope, normalized, row.tenant_id, row.store_id)] += row.n
    wanted = {}
    for (scope, normalized, tenant_id, store_id), count in sorted(totals.items(), key=lambda item: -item[1]):
        if count >= settings.HW_INCIDENT_SURGE_THRESHOLD and scope not in wanted and scope[1] != "None":
            wanted[scope] = (tenant_id, store_id, {"normalized_failure": normalized, "failed_operations": count,
                                                   "window_seconds": settings.HW_INCIDENT_SURGE_WINDOW_SECONDS})
    return wanted


def _stalled(db: Session, now: datetime) -> dict:
    """Gateway, jejíž circuit je už déle než práh zavřený, ale dohánění (priorita RECONNECT_CATCHUP) pořád čeká."""
    closed = db.execute(select(HardwareCircuit.gateway_id, HardwareCircuit.tenant_id, HardwareCircuit.store_id).where(
        HardwareCircuit.scope_type == CircuitScope.GATEWAY.value, HardwareCircuit.state == "CLOSED",
        HardwareCircuit.closed_at < now - timedelta(seconds=settings.HW_INCIDENT_STALLED_SECONDS),
        HardwareCircuit.closed_at > now - timedelta(hours=24))).all()
    if not closed:
        return {}
    waiting = dict(db.execute(text(
        "SELECT gateway_id, count(*) FROM hardware_operations WHERE COALESCE(gateway_id, store_id, tenant_id) = ANY(:lanes) "
        "AND priority = 30 AND status IN ('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY') "
        "AND next_attempt_at IS NOT NULL AND next_attempt_at < :cutoff GROUP BY 1").bindparams(bindparam("lanes", type_=_UUIDS)),
        {"lanes": [row.gateway_id for row in closed], "cutoff": now - timedelta(seconds=settings.HW_INCIDENT_STALLED_SECONDS)}).all())
    return {(_GATEWAY, str(row.gateway_id)): (row.tenant_id, row.store_id, {"waiting_operations": waiting[row.gateway_id]})
            for row in closed if waiting.get(row.gateway_id)}


def sync_incidents(db: Session, *, now: datetime | None = None) -> tuple[int, int]:
    """
    Srovná otevřené incidenty se stavem (dávkově, pevný počet dotazů). Jeden otevřený incident na rozsah; opakované
    vyhodnocení nic neduplikuje ani neposílá. Uzavírá se až po návratu: gateway není OFFLINE, její circuit je
    CLOSED a zaparkovaná práce uvolněná. STORE_OFFLINE zahrnuje GATEWAY_OFFLINE gateway téže prodejny.
    Vrací (otevřeno, uzavřeno). Commituje.
    """
    now = now or _utcnow()
    offline = db.execute(select(Gateway.id, Gateway.tenant_id, Gateway.store_id).where(
        Gateway.health_status == HealthStatus.OFFLINE.value, Gateway.lifecycle_status == "ACTIVE")).all()
    busy_circuits = db.execute(select(
        HardwareCircuit.scope_type, HardwareCircuit.tenant_id, HardwareCircuit.provider_connection_id, HardwareCircuit.store_id,
        HardwareCircuit.gateway_id, HardwareCircuit.state,
    ).where((HardwareCircuit.state != "CLOSED") | HardwareCircuit.release_pending.is_(True))).all()
    recovering_gateways = {row.gateway_id for row in busy_circuits if row.scope_type == CircuitScope.GATEWAY.value}
    recovering_stores = {row.store_id for row in busy_circuits if row.store_id is not None}
    pending = set(db.execute(select(Gateway.id).where(Gateway.health_reason.in_((_STABILIZED, _CATCHUP_PENDING)))).scalars())
    stores = {row.store_id for row in offline}
    totals = dict(db.execute(select(Gateway.store_id, text("count(*)")).where(
        Gateway.store_id.in_(list(stores)), Gateway.lifecycle_status == "ACTIVE").group_by(Gateway.store_id)).all()) if stores else {}
    offline_by_store: dict = defaultdict(list)
    for row in offline:
        offline_by_store[row.store_id].append(row)

    wanted: dict = {}
    for store_id, rows in offline_by_store.items():
        if len(rows) == totals.get(store_id, 0):
            wanted[(STORE_OFFLINE, _STORE, str(store_id))] = (rows[0].tenant_id, store_id, {"gateways_offline": len(rows)})
        else:
            for row in rows:
                wanted[(GATEWAY_OFFLINE, _GATEWAY, str(row.id))] = (row.tenant_id, store_id, {})
    for row in busy_circuits:
        if row.scope_type == CircuitScope.PROVIDER_CONNECTION.value and row.state != "CLOSED":
            wanted[(PROVIDER_UNAVAILABLE, _PROVIDER, str(row.provider_connection_id))] = (row.tenant_id, None, {"circuit_state": row.state})
        elif row.scope_type == CircuitScope.STORE.value and row.state != "CLOSED":
            # Prodejna je za danou connection nedostupná (circuit prodejny) — i když health jednotlivých gateway
            # ještě nedoběhl do OFFLINE. Jeden incident prodejny; incidenty jejích gateway zahrne.
            wanted.setdefault((STORE_OFFLINE, _STORE, str(row.store_id)),
                              (row.tenant_id, row.store_id, {"gateways_offline": len(offline_by_store.get(row.store_id, ())),
                                                             "circuit_state": row.state}))
    store_incidents = {key[2] for key in wanted if key[0] == STORE_OFFLINE}
    for key in [key for key, value in wanted.items() if key[0] == GATEWAY_OFFLINE and str(value[1]) in store_incidents]:
        del wanted[key]
    for (entity_type, entity_id), value in _surges(db, now).items():
        wanted[(DEVICE_FAILURE_SURGE, entity_type, entity_id)] = value
    for (entity_type, entity_id), value in _stalled(db, now).items():
        wanted[(RECONCILIATION_STALLED, entity_type, entity_id)] = value

    active = db.query(SystemEvent).filter(SystemEvent.is_resolved.is_(False), SystemEvent.event_type.in_(INCIDENT_TYPES)).all()
    existing = {(event.event_type, event.entity_type, event.entity_id) for event in active}
    opened = resolved = 0
    for key, (tenant_id, store_id, payload) in wanted.items():
        if key in existing:
            continue
        event_type, entity_type, entity_id = key
        event = emit_event(
            db, tenant_id=tenant_id, event_type=event_type, severity=_SEVERITY.get(event_type, "CRITICAL"), entity_type=entity_type,
            entity_id=entity_id, message=_MESSAGES[event_type], payload=payload or None, commit=False, dedupe=True,
        )
        if store_id is not None and getattr(event, "store_id", None) is None:
            event.store_id = store_id
        opened += 1
    for event in active:
        key = (event.event_type, event.entity_type, event.entity_id)
        if key in wanted:
            continue
        if event.event_type == GATEWAY_OFFLINE:
            gateway_id = uuid.UUID(event.entity_id)
            store_incident = (STORE_OFFLINE, _STORE, str(event.store_id)) in wanted
            # Zahrnuto do STORE_OFFLINE, nebo skutečně zpět: ne OFFLINE, circuit CLOSED, dohánění hotové.
            if not store_incident and (gateway_id in recovering_gateways or gateway_id in pending):
                continue
        elif event.event_type == STORE_OFFLINE and event.entity_id is not None:
            if uuid.UUID(event.entity_id) in recovering_stores:
                continue
        resolve_event(db, event, commit=False)
        resolved += 1
    db.commit()
    return opened, resolved
