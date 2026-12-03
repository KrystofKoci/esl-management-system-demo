"""
8A-2B-8: POLITIKA gateway health. Čisté funkce — žádná DB, žádné I/O, čas jen z pozorování / `now`.
DB část: app/services/gateway_health_service.py.

    zdroj (probe adaptéru · výsledek operace · poll · ruční zápis)  ->  GatewayObservation  ->  apply_observation
        -> čítače na řádku gateway + případný PŘECHOD stavu (zapisuje se jen skutečná změna)

Hierarchie health: provider connection -> prodejna -> gateway -> výjimky zařízení. Health gateway se NIKDY
neodvozuje z dostupnosti jednotlivých zařízení: pozorováním je jen to, co vypovídá o TRASE (gateway
odpověděla / je nedosažitelná). Zařízení, které neodpovídá, je důkaz, že gateway odpověděla.

PRAVIDLA (HealthPolicy, výchozí hodnoty z konfigurace HW_HEALTH_*):
    -> ONLINE     z UNKNOWN první úspěšné pozorování; z DEGRADED, jakmile okno neobsahuje selhání a latence je
                  pod prahem; z OFFLINE až po STABILIZACI: `stabilize_successes` úspěchů v řadě trvajících
                  aspoň `stabilize_seconds` (hystereze — kmitající gateway zůstává OFFLINE)
    -> DEGRADED   podíl selhání v okně `window_seconds` >= `degraded_failure_ratio`, nebo latence nad
                  `degraded_latency_ms`
    -> OFFLINE    `offline_failures` neúspěšných pozorování v řadě; žádné úspěšné pozorování (při běžícím monitoru) déle než
                  `heartbeat_seconds * stale_multiplier`; nebo OPEN circuit gateway
Kmitání nevyrobí bouři přechodů: do OFFLINE vede jen řada selhání, z OFFLINE jen stabilní řada úspěchů a
ONLINE <-> DEGRADED se změní nejvýš jednou za okno.

Vazba na circuit breaker (jediné rozhodovací místo o odeslání zůstává hardware_circuits): OFFLINE smí circuit
gateway OTEVŘÍT hned, health ho nikdy nezavírá — zavření jde vždy přes zkoušku v HALF_OPEN.
"""
import enum
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable, Mapping


class HealthStatus(str, enum.Enum):
    UNKNOWN = "UNKNOWN"
    ONLINE = "ONLINE"
    DEGRADED = "DEGRADED"
    OFFLINE = "OFFLINE"


class ObservationSource(str, enum.Enum):
    SIMULATOR = "SIMULATOR"                  # probe simulátoru (gateway-scoped)
    ADAPTER_POLL = "ADAPTER_POLL"            # observe_health adaptéru / trasa z periodického pollu
    OPERATION_OUTCOME = "OPERATION_OUTCOME"  # výsledek hardware operace (zdarma, bez dalšího I/O)
    MANUAL = "MANUAL"                        # ruční zápis (testy, ops)
    WEBHOOK = "WEBHOOK"                      # připraveno; žádný zdroj ho zatím nezapisuje


OBSERVATION_SOURCES = tuple(item.value for item in ObservationSource)


@dataclass(frozen=True, slots=True)
class GatewayObservation:
    """JEDNA normalizovaná struktura pro jakýkoli zdroj informace o health gateway."""
    observed_at: datetime
    source: ObservationSource
    reachable: bool
    latency_ms: int | None = None
    status: str | None = None                       # stav, jak ho hlásí zdroj (volný text adaptéru)
    metrics: Mapping[str, Any] | None = None
    firmware_version: str | None = None
    reported_capabilities: Mapping[str, Any] | None = None
    reason: str | None = None                       # normalizovaný kód nedostupnosti (GATEWAY_OFFLINE, ...)
    # Pozorování na úrovni gateway (probe) — počítá se jako heartbeat. Výsledek operace / pollu jím není.
    heartbeat: bool = False


@dataclass(frozen=True, slots=True)
class HealthPolicy:
    heartbeat_seconds: float = 60.0
    stale_multiplier: float = 3.0
    offline_failures: int = 3
    window_seconds: float = 120.0
    degraded_failure_ratio: float = 0.3
    degraded_latency_ms: int = 2000
    stabilize_seconds: float = 30.0
    stabilize_successes: int = 2

    @property
    def stale_seconds(self) -> float:
        return self.heartbeat_seconds * self.stale_multiplier


@dataclass(frozen=True, slots=True)
class Transition:
    from_status: str
    to_status: str
    reason: str


def _degraded(gateway, policy: HealthPolicy) -> str | None:
    total = gateway.health_window_ok + gateway.health_window_fail
    if gateway.health_window_fail > 0 and total > 0 and gateway.health_window_fail / total >= policy.degraded_failure_ratio:
        return "FAILURE_RATIO"
    if gateway.health_latency_ms is not None and gateway.health_latency_ms > policy.degraded_latency_ms:
        return "HIGH_LATENCY"
    return None


def apply_observation(gateway, observation: GatewayObservation, policy: HealthPolicy) -> Transition | None:
    """
    Zapíše pozorování do čítačů `gateway` (řádek Gateway nebo objekt se stejnými atributy) a vrátí PŘECHOD,
    pokud se stav změnil; jinak None. Stav i `health_changed_at` nastavuje tady — volající jen ukládá.
    """
    at = observation.observed_at
    started = gateway.health_window_started_at
    if started is None or (at - started).total_seconds() > policy.window_seconds:
        gateway.health_window_started_at, gateway.health_window_ok, gateway.health_window_fail = at, 0, 0
    gateway.health_source = observation.source.value
    if observation.heartbeat:
        gateway.last_heartbeat_at = at
    if observation.reachable:
        gateway.health_ok_streak += 1
        gateway.health_fail_streak = 0
        gateway.health_window_ok += 1
        if gateway.health_ok_since is None:
            gateway.health_ok_since = at
        gateway.last_seen_at = at
        if observation.latency_ms is not None:
            gateway.health_latency_ms = int(observation.latency_ms)
        if observation.firmware_version:
            gateway.firmware_version = observation.firmware_version[:50]
        if observation.reported_capabilities is not None:
            gateway.reported_capabilities = dict(observation.reported_capabilities)
            gateway.capabilities_reported_at = at
        if observation.metrics is not None:
            gateway.reported_metrics = dict(observation.metrics)
    else:
        gateway.health_fail_streak += 1
        gateway.health_ok_streak = 0
        gateway.health_ok_since = None
        gateway.health_window_fail += 1

    current = HealthStatus(gateway.health_status)
    target, reason = current, observation.reason or ("REACHABLE" if observation.reachable else "UNREACHABLE")
    if current is HealthStatus.OFFLINE:
        stable = (observation.reachable and gateway.health_ok_streak >= policy.stabilize_successes
                  and (at - gateway.health_ok_since).total_seconds() >= policy.stabilize_seconds)
        if stable:
            target, reason = HealthStatus.ONLINE, "STABILIZED"
            # Nové okno: selhání z doby výpadku nesmí čerstvě stabilizovanou gateway hned označit za DEGRADED.
            gateway.health_window_started_at, gateway.health_window_ok, gateway.health_window_fail = at, 1, 0
    elif not observation.reachable and gateway.health_fail_streak >= policy.offline_failures:
        target = HealthStatus.OFFLINE
    else:
        # Gateway, o které se zatím ví jen to, že neodpovídá, není "zhoršená": zůstává UNKNOWN až do prahu OFFLINE.
        degraded = _degraded(gateway, policy) if (observation.reachable or current is not HealthStatus.UNKNOWN) else None
        if degraded is not None:
            target, reason = HealthStatus.DEGRADED, degraded
        elif observation.reachable:
            target = HealthStatus.ONLINE
    return _move(gateway, target, reason, at)


def apply_staleness(gateway, policy: HealthPolicy, now: datetime, *, circuit_open: bool = False) -> Transition | None:
    """Časové a odvozené přechody (dávkově z periodického vyhodnocení): OPEN circuit gateway a příliš staré
    poslední úspěšné pozorování znamenají OFFLINE. Gateway, o které se nikdy nic nedozvědělo, zůstává UNKNOWN."""
    current = HealthStatus(gateway.health_status)
    if current is HealthStatus.OFFLINE:
        return None
    if circuit_open:
        return _move(gateway, HealthStatus.OFFLINE, "CIRCUIT_OPEN", now)
    if current is HealthStatus.UNKNOWN or gateway.last_seen_at is None:
        return None
    # Zastaralost se smí vyvodit, jen když monitor gateway opravdu zkoušel: po mezeře ve vyhodnocování (výpadek
    # brokeru, deploy) je starý i poslední pokus o heartbeat — to je dluh monitoru, ne porucha gateway.
    if gateway.last_heartbeat_at is None or (now - gateway.last_heartbeat_at).total_seconds() > policy.stale_seconds:
        return None
    if (now - gateway.last_seen_at).total_seconds() > policy.stale_seconds:
        return _move(gateway, HealthStatus.OFFLINE, "STALE", now)
    return None


def _move(gateway, target: HealthStatus, reason: str, at: datetime) -> Transition | None:
    if target.value == gateway.health_status:
        return None
    previous = gateway.health_status
    gateway.health_status, gateway.health_changed_at, gateway.health_reason = target.value, at, reason[:64]
    if target is HealthStatus.OFFLINE:
        gateway.health_ok_streak, gateway.health_ok_since = 0, None
    return Transition(previous, target.value, reason[:64])


def store_health(statuses: Iterable[str]) -> dict:
    """
    Health prodejny = PROJEKCE z jejích gateway (neukládá se): všechny OFFLINE -> OFFLINE; aspoň jedna
    OFFLINE nebo DEGRADED -> DEGRADED; aspoň jedna ONLINE a žádná horší -> ONLINE; jinak UNKNOWN.
    """
    counts = {status.value: 0 for status in HealthStatus}
    for status in statuses:
        counts[HealthStatus(status).value] += 1
    total = sum(counts.values())
    if total == 0:
        status = HealthStatus.UNKNOWN
    elif counts["OFFLINE"] == total:
        status = HealthStatus.OFFLINE
    elif counts["OFFLINE"] or counts["DEGRADED"]:
        status = HealthStatus.DEGRADED
    elif counts["ONLINE"]:
        status = HealthStatus.ONLINE
    else:
        status = HealthStatus.UNKNOWN
    return {"status": status.value, "gateways_total": total, "gateways_online": counts["ONLINE"],
            "gateways_degraded": counts["DEGRADED"], "gateways_offline": counts["OFFLINE"],
            "gateways_unknown": counts["UNKNOWN"]}
