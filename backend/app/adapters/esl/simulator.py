"""
Simulator adapter — plně funkční referenční provider pro vývoj a testování bez fyzického hardware
(spec bod 16). Od 8A-2B-3 běží nad perzistentní topologií:

    Tenant -> ESLProviderConnection(SIMULATED) -> Store -> Gateway -> ESLDevice

SÉMANTIKA DESIRED/ACTUAL: odeslání obsahu ho jen uloží jako "pending" a simuluje přijetí příkazu
(může i selhat). Zařízení ho "aplikuje" (pending -> confirmed) s danou pravděpodobností / zpožděním,
přesně jako reálný ESL, který příkaz přijme, ale EPD refresh ještě nestihl. Potvrzený obsah vrací
JEN čerstvý dotaz (`query(fresh=True)` / v1 `refresh_status`).

POTVRZENÍ OBSAHU (8A-2B-5): simulátor vidí, co virtuální displej skutečně zobrazuje, takže z
POTVRZENÉHO obrazu spočítá normalizovaný otisk (`ContentEvidence.content_fingerprint`, stejná funkce
jako pro desired obsah) — proto je referenčním providerem pro DISPLAY_CONFIRMED. `pending` znamená
"přijatý obsah ještě není vykreslený" (`update_in_flight`), nic se neporovnává podle ceny.
`pending_price` / `confirmed_price` jsou jen popisek z v1 fasády pro starší testy; běžný provoz (v2)
žádnou cenu neposílá a o potvrzení nerozhodují.

STAV V REDIS (jen simulátor — reálné adaptéry čtou stav z fyzického zařízení):
- zařízení:  esl:simulator:conn:<connection_id>:device:<hardware_id>
- prodejna:  esl:simulator:conn:<connection_id>:store:<store_id>:offline
- gateway:   esl:simulator:conn:<connection_id>:gateway:<gateway_id>:offline
- index:     esl:simulator:hw-index:<hardware_id> -> connection_id   (jen pro v1 fasádu, viz níže)
Klíč nese stabilní ID connection, takže stejné `hardware_id` ve dvou connection jsou dvě různá
zařízení. Redis se čte při KAŽDÉM přístupu a je JEDINÝ stav simulátoru (backend, worker a beat
jsou samostatné procesy, každý s vlastní instancí adaptéru); instance adaptéru nedrží nic.

PŘECHOD Z LEGACY KLÍČŮ (`esl:simulator:device:<hardware_id>`): když nový klíč chybí, přečte se
legacy klíč, obsah se ověří a ZKOPÍRUJE do nového klíče; od té chvíle platí jen nový. Nový klíč má
vždy přednost a zapisuje se výhradně do něj. Legacy klíče se hromadně nemažou (zůstávají jako
zbytek do pozdějšího úklidu); samotné legacy klíče dál používají jen zařízení bez connection.

DOSAŽITELNOST je hierarchická a vyhodnocuje se při každém submit/query:
    prodejna offline  ->  nedosažitelná všechna její zařízení
    gateway offline   ->  nedosažitelná zařízení za touto gateway (jiné gateway téže prodejny ne)
    zařízení offline  ->  jen toto zařízení
Vyšší úroveň má přednost; po jejím zotavení dál platí stav nižší úrovně. Jsou to poruchy
simulátoru pro testování — nezapisují se do auditu, událostí ani gateway_health_transitions.

PORUCHY zařízení (vše v jeho stavu v Redis, ztráta Redis je vynuluje):
- `always_fail`                 trvalé odmítnutí            -> REJECTED_PERMANENT / UPDATE_REJECTED
- `fail_next_n_updates`         dočasné odmítnutí N pokusů  -> REJECTED_TRANSIENT / UPDATE_REJECTED
- `rate_limit_next_n_updates`   provider omezuje            -> RATE_LIMITED + retry_after
- `timeout_next_n_updates`      nejistý výsledek            -> UNKNOWN_OUTCOME / TIMEOUT; s `timeout_applies`
                                se obsah PŘESTO aplikuje a pravdu zjistí až následný dotaz
- `confirm_delay_seconds`       zpožděné potvrzení: ACCEPTED, obsah je pending do uplynutí lhůty
- `readback_mismatch`           přijato, ale potvrzený obsah se liší od odeslaného
- `apply_probability`           pravděpodobnost okamžitého potvrzení (0 = zůstane pending)

Nativní dávky simulátor nemá (`supports_batch_submit=False`), proto nemodeluje ani limit dávky.

ATOMICITA A VLÁKNA (8A-SCALE-1F): stav zařízení je JEDEN klíč a každá změna je "přečti -> uprav -> zapiš, jen když
se klíč mezitím nezměnil" (compare-and-set jedním skriptem v Redis; při kolizi se celá operace zopakuje nad čerstvým
stavem). Souběžné čtení (poll) proto nikdy nepřepíše právě zapsaný obraz starým a čtenář nikdy nevidí rozepsaný
stav — dřív čerstvé čtení ukládalo celý záznam a mohlo zápis obrazu vrátit zpět (SCALE-1: nesouhlas zpětného čtení).
Adaptér je bezpečný pro souběžná volání z více vláken (`thread_safe=True`): instance nedrží stav, stav jednoho
volání je v `threading.local` a klient Redis má vlastní pool spojení.

PAMĚŤ (8A-SCALE-1G): stav zařízení NEDRŽÍ obraz. Při odeslání se z bajtů spočítá checksum (SHA-256 wire payloadu =
`content_hash` wire artefaktu v DB) a normalizovaný otisk; potvrzený obsah je dvojice (checksum, otisk). Zpětné čtení
porovnává jen otisk, takže obraz nepotřebuje; vývojářský náhled si obraz dohledá v DB podle checksumu
(`/api/esl/{id}/simulator`). Záznam se ukládá kompaktně — pole s výchozí hodnotou se vynechají. Čtení stav
NEpřepisuje (last_seen se hlásí jako čas čtení); zapisuje se jen skutečná změna (zpožděné potvrzení, převod starého
záznamu s obrazem). Starý záznam s obrazem (`*_image_base64`) se při prvním čtení převede.

HROMADNÉ ČTENÍ PO BRÁNĚ (8A-SCALE-1G, `query_gateway`): jeden MGET pro všechna zařízení gateway + příznaky poruch;
výsledek je pro každý target shodný s `query()`.
"""
import base64
import hashlib
import json
import random
import threading
import time
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timedelta, timezone
from typing import Sequence

import redis

from app.adapters.esl.base import ESLAdapter, DeviceStatusResult, OperationResult
from app.adapters.esl.encoders import SimulatorEncoder
from app.core.config import settings
from app.hardware.content_fingerprint import content_fingerprint
from app.hardware.contracts import (
    AdapterContext, AdapterDescriptor, CanonicalImage, ConfirmationLevel, ContentEvidence, DeviceModelInfo,
    DeviceTarget, EncodedPayload, ESLAdapterV2, OperationKind, OutcomeClass, ProviderCapabilities, QueryResult,
    HealthObservation, SubmitOutcome, SubmitRequest,
)

_LEGACY_KEY_PREFIX = "esl:simulator:device:"
_REDIS_KEY_PREFIX = _LEGACY_KEY_PREFIX  # historické jméno (perf nástroje, testy)
_SCOPE_PREFIX = "esl:simulator:conn:"
_INDEX_PREFIX = "esl:simulator:hw-index:"
_MISMATCH_BYTES = b"SIMULATED-READBACK-MISMATCH"
_MISMATCH_IMAGE = base64.b64encode(_MISMATCH_BYTES).decode("ascii")   # historické jméno (perf nástroje)
# 8A-SCALE-1G: checksum „jiného obsahu“, který displej s `readback_mismatch` potvrdí (otisk se dopočítá jednou).
MISMATCH_CHECKSUM = hashlib.sha256(_MISMATCH_BYTES).hexdigest()
_mismatch_fingerprint: list = []


def _mismatch_evidence() -> "tuple[str, str]":
    if not _mismatch_fingerprint:
        _mismatch_fingerprint.append(content_fingerprint(_MISMATCH_BYTES))
    return MISMATCH_CHECKSUM, _mismatch_fingerprint[0]

# Sdílené sync Redis spojení — zbytek backendu je taky sync.
_redis_client = redis.Redis.from_url(settings.REDIS_URL, decode_responses=True)
# 8A-2B-8: stav JEDNOHO volání adaptéru (vlákno): simulovaná latence gateway a "úložiště stavu není dostupné".
_io_state = threading.local()
# Compare-and-set stavu zařízení: zapiš ARGV[2], jen když klíč drží přesně ARGV[1] ('' = klíč neexistuje).
_CAS = _redis_client.register_script("""
local current = redis.call('GET', KEYS[1])
if (current == false and ARGV[1] == '') or current == ARGV[1] then
    redis.call('SET', KEYS[1], ARGV[2])
    return 1
end
return 0
""")
_CAS_RETRIES = 50


class _Conflict(Exception):
    """Stav zařízení mezi přečtením a zápisem změnil někdo jiný — operace se zopakuje nad čerstvým stavem."""


def _atomic(operation):
    """Provede `operation()` (přečti -> uprav -> zapiš) tak, aby se neztratila žádná souběžná změna téhož zařízení."""
    _io_state.atomic = True
    try:
        for _ in range(_CAS_RETRIES):
            try:
                return operation()
            except _Conflict:
                continue
    finally:
        _io_state.atomic = False
    return operation()   # vyčerpané pokusy (prakticky nedosažitelné): poslední běh bez opakování, zápis se při kolizi vynechá
SIMULATED_GATEWAY_FIRMWARE = "sim-gw-1.0"
SIMULATED_GATEWAY_CAPABILITIES = {"max_devices": 5000, "supports_readback": True}


def _utcnow() -> datetime:
    """Hodiny simulátoru — testy je nahrazují, aby zpožděné potvrzení nevyžadovalo čekání."""
    return datetime.now(timezone.utc)


def device_state_key(connection_id, hardware_id: str) -> str:
    if connection_id is None:
        return f"{_LEGACY_KEY_PREFIX}{hardware_id}"
    return f"{_SCOPE_PREFIX}{connection_id}:device:{hardware_id}"


def hardware_index_key(hardware_id: str) -> str:
    return f"{_INDEX_PREFIX}{hardware_id}"


def store_offline_key(connection_id, store_id) -> str:
    return f"{_SCOPE_PREFIX}{connection_id}:store:{store_id}:offline"


def gateway_latency_key(connection_id, gateway_id) -> str:
    return f"{_SCOPE_PREFIX}{connection_id}:gateway:{gateway_id}:latency_ms"


def gateway_offline_key(connection_id, gateway_id) -> str:
    return f"{_SCOPE_PREFIX}{connection_id}:gateway:{gateway_id}:offline"


@dataclass(frozen=True)
class _Route:
    """Kudy se k zařízení jde. `connection_id=None` = zařízení bez connection (legacy klíč, bez domén poruch)."""
    connection_id: str | None = None
    store_id: str | None = None
    gateway_id: str | None = None


def _route(connection_id=None, store_id=None, gateway_id=None) -> _Route:
    return _Route(*(str(v) if v is not None else None for v in (connection_id, store_id, gateway_id)))


@dataclass
class _VirtualDevice:
    hardware_id: str
    battery_percentage: int = 95
    signal_strength: int = -55  # RSSI dBm
    online: bool = True
    last_seen: str = field(default_factory=lambda: _utcnow().isoformat())

    # Co bylo naposledy ODESLÁNO (příkaz), vs. co zařízení POTVRZENĚ zobrazuje. 8A-SCALE-1G: místo obrazu checksum
    # wire bajtů + normalizovaný otisk (viz docstring modulu, PAMĚŤ).
    pending_checksum: str | None = None
    pending_fingerprint: str | None = None
    pending_price: float | None = None
    confirmed_checksum: str | None = None
    confirmed_fingerprint: str | None = None
    confirmed_price: float | None = None
    confirmed_at: str | None = None

    # Ovládání simulace chyb (viz docstring modulu).
    force_next_update_failure: bool = False  # jednorázová zkratka pro fail_next_n_updates=1
    fail_next_n_updates: int = 0
    always_fail: bool = False
    apply_probability: float = 1.0

    capabilities: dict = field(default_factory=lambda: {
        "display": True, "colors": ["black", "white"], "qr": True, "barcode": True,
        "nfc": False, "led": True, "temperature_sensor": False, "battery": True, "ota": False,
    })

    # 8A-2B-3
    timeout_next_n_updates: int = 0
    timeout_applies: bool = True
    rate_limit_next_n_updates: int = 0
    rate_limit_retry_after: float = 30.0
    confirm_delay_seconds: float = 0.0
    pending_due_at: str | None = None
    readback_mismatch: bool = False

    # 8A-2B-5: přijatý obsah, který displej ještě nevykreslil (do aplikace pending -> confirmed).
    update_in_flight: bool = False


_DEVICE_FIELDS = frozenset(f.name for f in fields(_VirtualDevice))
# 8A-SCALE-1G: výchozí hodnoty polí — kompaktní záznam je vynechává (last_seen a hardware_id se ukládají vždy).
_DEFAULTS = {f.name: getattr(_VirtualDevice(hardware_id="-"), f.name) for f in fields(_VirtualDevice)
             if f.name not in ("hardware_id", "last_seen")}


def _serialize(dev: "_VirtualDevice") -> str:
    data = asdict(dev)
    return json.dumps({k: v for k, v in data.items() if k not in _DEFAULTS or v != _DEFAULTS[k]}, separators=(",", ":"))


def _content_evidence(dev: "_VirtualDevice") -> "tuple[str | None, str] | None":
    """(wire checksum, normalizovaný otisk) obsahu, který displej POTVRZENĚ zobrazuje; None = nic."""
    if not dev.confirmed_fingerprint:
        return None
    return dev.confirmed_checksum, dev.confirmed_fingerprint


def _image_evidence(b64: str | None) -> "tuple[str | None, str | None]":
    if not b64:
        return None, None
    image = base64.b64decode(b64)
    return hashlib.sha256(image).hexdigest(), content_fingerprint(image)


def _parse_device(raw: str | None, hardware_id: str) -> "_VirtualDevice | None":
    """Uložený stav -> zařízení. Neplatný nebo cizí záznam (jiné hardware_id) se ignoruje. Záznam starší verze
    s obrazem (`pending_image_base64` / `confirmed_image_base64`) se převede na checksum + otisk a označí k přepisu."""
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("hardware_id") != hardware_id:
        return None
    legacy = "pending_image_base64" in data or "confirmed_image_base64" in data or "confirmed_evidence" in data
    # Neznámá pole (stav zapsaný novější verzí) se přeskočí místo pádu.
    dev = _VirtualDevice(**{k: v for k, v in data.items() if k in _DEVICE_FIELDS})
    if legacy:
        dev.pending_checksum, dev.pending_fingerprint = _image_evidence(data.get("pending_image_base64"))
        dev.confirmed_checksum, dev.confirmed_fingerprint = _image_evidence(data.get("confirmed_image_base64"))
        dev.__dict__["_rewrite"] = True   # převedený záznam se při nejbližší příležitosti zapíše v novém tvaru
    return dev


# Deklarace odpovídá tomu, co simulátor SKUTEČNĚ dělá. Příkazy vyřizuje synchronně po jednom (žádná
# nativní dávka, ID operace, idempotence, webhooky, discovery ani health gateway) a umí nezávisle
# přečíst potvrzený obsah virtuálního displeje — proto readback a DISPLAY_CONFIRMED.
_DESCRIPTOR = AdapterDescriptor(
    adapter_key="simulator",
    display_name="ESL Simulator",
    capabilities=ProviderCapabilities(
        supports_batch_submit=False, supports_async_operations=False, supports_operation_id=False,
        supports_idempotency_key=False, supports_status_query=True, supports_readback=True,
        supports_webhooks=False, supports_discovery=False, supports_health_observation=True,
        thread_safe=True,
        supports_gateway_query=True,   # 8A-SCALE-1G: stav celé gateway jedním MGET (query_gateway)
        max_confirmation_level=ConfirmationLevel.DISPLAY_CONFIRMED,
        supported_operations=frozenset({
            OperationKind.PROVISION, OperationKind.DEPROVISION, OperationKind.DISPLAY_UPDATE,
            OperationKind.IDENTIFY, OperationKind.REBOOT,
        }),
        supported_payload_formats=("PNG",),
        supported_connection_modes=("SIMULATED",),
        encoder_key=SimulatorEncoder.encoder_key, encoder_version=SimulatorEncoder.encoder_version,
        encoder_consumes_panel=SimulatorEncoder.consumes_panel,
    ),
)
_ENCODER = SimulatorEncoder()


@dataclass(frozen=True)
class _Result:
    outcome_class: OutcomeClass
    error_code: str | None = None
    message: str = ""
    retry_after: float | None = None


_UNREACHABLE = {
    "STORE": _Result(OutcomeClass.UNREACHABLE, "STORE_OFFLINE", "Prodejna je nedosažitelná, příkaz nelze doručit (simulováno)"),
    "GATEWAY": _Result(OutcomeClass.UNREACHABLE, "GATEWAY_OFFLINE", "Gateway je nedosažitelná, příkaz nelze doručit (simulováno)"),
    "DEVICE": _Result(OutcomeClass.UNREACHABLE, "DEVICE_OFFLINE", "Zařízení je offline, příkaz nelze doručit"),
}
_NOT_FOUND = _Result(OutcomeClass.REJECTED_PERMANENT, "DEVICE_NOT_FOUND")


def _v1(result: _Result) -> OperationResult:
    return OperationResult(success=result.outcome_class is OutcomeClass.ACCEPTED, message=result.message, error_code=result.error_code)


class SimulatorAdapter(ESLAdapter, ESLAdapterV2):
    """
    JEDNA implementace chování (primitiva `_provision`/`_display`/`_read`/...), dvě projekce:
    - Adapter Contract v2 (`describe`/`encode`/`submit`/`query`) — tudy jde veškerý běžný provoz;
      routing (connection, prodejna, gateway) jde z `AdapterContext` + `DeviceTarget`,
    - v1 fasáda adresovaná jen `hardware_id` (`connect`, `update_display`, `refresh_status`, ...) —
      zachovaná pro starší testy. Connection si dohledá přes index v Redis; nezná prodejnu ani
      gateway, takže nevidí jejich poruchy. Platí, jen dokud je `hardware_id` globálně unikátní.

    Řídicí metody (`set_online`, `set_fault`, ...) berou volitelné `connection_id`; bez něj se
    použije stejný index jako u v1 fasády.

    Instance je BEZ STAVU: veškerý stav simulovaných zařízení je v Redis, na `self` se neukládá nic
    (ani z kontextu volání, ani mezipaměť zařízení). Proto je singleton bezpečný pro souběžná volání
    a každý proces (backend, worker, beat) vidí totéž.
    """

    adapter_type = "simulator"

    # --- úložiště stavu ----------------------------------------------------------------------

    def _indexed_route(self, hardware_id: str) -> _Route:
        """Route pro volání adresované jen `hardware_id` (v1 fasáda, řídicí metody bez connection)."""
        try:
            return _Route(connection_id=_redis_client.get(hardware_index_key(hardware_id)))
        except redis.RedisError:
            return _Route()

    def _control_route(self, hardware_id: str, connection_id) -> _Route:
        return _route(connection_id) if connection_id is not None else self._indexed_route(hardware_id)

    def _fetch(self, route: _Route, hardware_id: str) -> "tuple[_VirtualDevice | None, str | None]":
        """
        Zařízení + nadřazená porucha ("STORE" | "GATEWAY" | None) JEDNÍM dotazem do Redis. Když chybí
        nový klíč, zkusí legacy klíč a platný obsah zkopíruje do nového (viz docstring modulu).
        """
        seen = _io_state.seen = {}      # co o klíčích zařízení vidělo TOTO volání (pro compare-and-set v _store)
        try:
            if route.connection_id is None:
                raw = seen[device_state_key(None, hardware_id)] = _redis_client.get(device_state_key(None, hardware_id))
                dev, blocked = _parse_device(raw, hardware_id), None
            else:
                keys = [device_state_key(route.connection_id, hardware_id)]
                if route.store_id:
                    keys.append(store_offline_key(route.connection_id, route.store_id))
                if route.gateway_id:
                    keys.append(gateway_offline_key(route.connection_id, route.gateway_id))
                    keys.append(gateway_latency_key(route.connection_id, route.gateway_id))  # 8A-2B-8, týž MGET
                values = _redis_client.mget(keys)
                seen[keys[0]] = values[0]
                flags = dict(zip(keys[1:], values[1:]))
                if route.gateway_id:
                    _io_state.latency_ms = int(flags.get(gateway_latency_key(route.connection_id, route.gateway_id)) or 0)
                blocked = None
                if route.store_id and flags.get(store_offline_key(route.connection_id, route.store_id)):
                    blocked = "STORE"
                elif route.gateway_id and flags.get(gateway_offline_key(route.connection_id, route.gateway_id)):
                    blocked = "GATEWAY"
                dev = _parse_device(values[0], hardware_id)
                if dev is None:
                    dev = _parse_device(_redis_client.get(device_state_key(None, hardware_id)), hardware_id)
                    if dev is not None:
                        self._store(route, dev, index=True)
        except redis.RedisError:
            # Výpadek Redis nesmí shodit volajícího: zařízení se jeví jako neznámé, request projde.
            # 8A-2B-8: fyzický příkaz ale nesmí předstírat "zařízení neexistuje" — viz `_submit_one`.
            _io_state.backend_down = True
            return None, None
        return dev, blocked

    def _store(self, route: _Route, dev: _VirtualDevice, *, index: bool = False) -> None:
        key, value = device_state_key(route.connection_id, dev.hardware_id), _serialize(dev)
        seen = getattr(_io_state, "seen", None)
        try:
            if seen is not None and key in seen:
                # Zápis jen nad stavem, který toto volání četlo; jinak se celá operace zopakuje (viz _atomic).
                if not _CAS(keys=[key], args=[seen[key] or "", value]):
                    if getattr(_io_state, "atomic", False):
                        raise _Conflict()
                    return   # mimo _atomic (založení výchozího stavu, kopie legacy klíče): platí souběžný zápis
                seen[key] = value
            else:
                _redis_client.set(key, value)
            if index and route.connection_id is not None:
                _redis_client.set(hardware_index_key(dev.hardware_id), route.connection_id)
        except redis.RedisError:
            _io_state.backend_down = True

    def _obtain(self, route: _Route, hardware_id: str) -> "tuple[_VirtualDevice, str | None]":
        dev, blocked = self._fetch(route, hardware_id)
        if dev is None:
            dev = _VirtualDevice(hardware_id=hardware_id)
            self._store(route, dev, index=True)
        return dev, blocked

    # Hardware-id-only pomocníci pro starší testy a nástroje (stejné úložiště, route z indexu).

    def _get_or_create(self, hardware_id: str) -> _VirtualDevice:
        return self._obtain(self._indexed_route(hardware_id), hardware_id)[0]

    def _load(self, hardware_id: str) -> "_VirtualDevice | None":
        return self._fetch(self._indexed_route(hardware_id), hardware_id)[0]

    def _persist(self, dev: _VirtualDevice) -> None:
        _io_state.seen = None   # zápis bez předchozího čtení v tomto volání: bezpodmínečný
        self._store(self._indexed_route(dev.hardware_id), dev)

    # --- Adapter Contract v2 -----------------------------------------------------------------

    def describe(self) -> AdapterDescriptor:
        return _DESCRIPTOR

    def wire_encoder(self) -> SimulatorEncoder:
        """8A-2B-10: encoder render pipeline (wire artefakt vzniká už při renderu, ne při odeslání)."""
        return _ENCODER

    def encode(self, image: CanonicalImage, model: DeviceModelInfo | None = None) -> EncodedPayload:
        """Virtuální displej zobrazuje kanonický PNG beze změny (pass-through)."""
        if image.format.upper() != "PNG":
            raise ValueError(f"Simulátor přijímá jen PNG, ne {image.format!r}")
        return EncodedPayload(data=image.data, format="PNG", checksum=hashlib.sha256(image.data).hexdigest())

    @staticmethod
    def _route_for(context: AdapterContext, target: DeviceTarget) -> _Route:
        return _route(context.provider_connection_id, target.store_id, target.gateway_id)

    def submit(self, context: AdapterContext, requests: Sequence[SubmitRequest]) -> list[SubmitOutcome]:
        return [self._submit_one(self._route_for(context, request.target), request) for request in requests]

    def _submit_one(self, route: _Route, request: SubmitRequest) -> SubmitOutcome:
        hardware_id, kind = request.target.hardware_id, request.kind
        _io_state.backend_down, _io_state.latency_ms = False, 0
        result = self._execute(route, request, hardware_id, kind)
        if _io_state.backend_down:
            # 8A-2B-8: stav simulátoru (Redis) není dostupný = "provider" neodpovídá. Normalizovaně je to
            # nedostupná TRASA (operace počká na konektivitu), ne odmítnutí zařízením ani úspěch naslepo.
            result = _Result(OutcomeClass.UNREACHABLE, "PROVIDER_UNAVAILABLE", "Simulátor: úložiště stavu není dostupné")
        elif _io_state.latency_ms > 0:
            time.sleep(min(_io_state.latency_ms, 30_000) / 1000)  # simulovaná odezva gateway (příkaz už je zpracován)
        accepted = result.outcome_class is OutcomeClass.ACCEPTED
        return SubmitOutcome(
            request_id=request.request_id, outcome_class=result.outcome_class, error_code=result.error_code,
            message=result.message, retry_after=result.retry_after,
            # Příkaz převzalo samo virtuální zařízení; zobrazení dokládá až query() (readback).
            confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED if accepted else ConfirmationLevel.NONE,
        )

    def observe_health(self, context: AdapterContext, gateway_ids: Sequence = (), *, stores=None) -> list[HealthObservation]:
        """8A-2B-8: read-only stav gateway — JEDEN MGET pro celou dávku (příznaky poruch gateway a prodejny,
        simulovaná latence), žádné zařízení se neosloví. Nedostupný Redis = žádná gateway není dosažitelná."""
        connection_id, now, stores = context.provider_connection_id, _utcnow(), stores or {}
        ids = list(gateway_ids)
        keys = []
        for gateway_id in ids:
            keys += [gateway_offline_key(connection_id, gateway_id), gateway_latency_key(connection_id, gateway_id),
                     store_offline_key(connection_id, stores.get(gateway_id, "-"))]
        try:
            values = _redis_client.mget(keys) if keys else []
        except redis.RedisError:
            return [HealthObservation(reachable=False, gateway_id=g, status="OFFLINE", observed_at=now,
                                      error_code="PROVIDER_UNAVAILABLE", message="Simulátor není dostupný") for g in ids]
        observations = []
        for index, gateway_id in enumerate(ids):
            offline, latency, store_offline = values[3 * index: 3 * index + 3]
            if store_offline or offline:
                code = "STORE_OFFLINE" if store_offline else "GATEWAY_OFFLINE"
                observations.append(HealthObservation(reachable=False, gateway_id=gateway_id, status="OFFLINE",
                                                      observed_at=now, error_code=code, message=code))
            else:
                observations.append(HealthObservation(
                    reachable=True, gateway_id=gateway_id, status="ONLINE", observed_at=now, latency_ms=int(latency or 0),
                    firmware_version=SIMULATED_GATEWAY_FIRMWARE, reported_capabilities=dict(SIMULATED_GATEWAY_CAPABILITIES),
                    metrics={"simulated_latency_ms": int(latency or 0)},
                ))
        return observations

    def _execute(self, route: _Route, request: SubmitRequest, hardware_id: str, kind: OperationKind) -> "_Result":
        if kind is OperationKind.DISPLAY_UPDATE:
            result = self._display(route, hardware_id, request.payload.data, None)
        elif kind is OperationKind.PROVISION:
            result = self._provision(route, hardware_id)
        elif kind is OperationKind.DEPROVISION:
            result = self._deprovision(route, hardware_id)
        elif kind is OperationKind.IDENTIFY:
            result = self._identify(route, hardware_id)
        elif kind is OperationKind.REBOOT:
            result = self._reboot(route, hardware_id)
        else:
            result = _Result(OutcomeClass.REJECTED_PERMANENT, "NOT_SUPPORTED", f"Operace {kind.value} není simulátorem podporována")
        return result

    def query(self, context: AdapterContext, targets: Sequence[DeviceTarget], *, fresh: bool = True) -> list[QueryResult]:
        results = []
        for target in targets:
            dev, blocked = self._read(self._route_for(context, target), target.hardware_id, fresh=fresh)
            results.append(self._to_query_result(target, dev, blocked, fresh))
        return results

    # --- v1 ESLAdapter interface (kompatibilní projekce týchž primitiv) ------------------------

    def connect(self, hardware_id: str, metadata: dict) -> OperationResult:
        return _v1(self._provision(self._indexed_route(hardware_id), hardware_id))

    def disconnect(self, hardware_id: str) -> OperationResult:
        return _v1(self._deprovision(self._indexed_route(hardware_id), hardware_id))

    def get_status(self, hardware_id: str) -> DeviceStatusResult:
        dev, blocked = self._read(self._indexed_route(hardware_id), hardware_id, fresh=False)
        if not dev:
            return DeviceStatusResult(status="UNKNOWN")
        return self._to_status_result(dev, blocked, fresh=False)

    def update_display(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG", price: float | None = None) -> OperationResult:
        return _v1(self._display(self._indexed_route(hardware_id), hardware_id, image_bytes, price))

    def refresh_status(self, hardware_id: str) -> DeviceStatusResult:
        """Vynucené, nezávislé přečtení potvrzeného stavu — jediný legitimní zdroj pro actual_state."""
        dev, blocked = self._read(self._indexed_route(hardware_id), hardware_id, fresh=True)
        if not dev:
            return DeviceStatusResult(status="UNKNOWN")
        return self._to_status_result(dev, blocked, fresh=True)

    def identify(self, hardware_id: str) -> OperationResult:
        return _v1(self._identify(self._indexed_route(hardware_id), hardware_id))

    def get_capabilities(self, hardware_id: str) -> dict:
        dev = self._load(hardware_id)
        return dev.capabilities if dev else {}

    def reboot(self, hardware_id: str) -> OperationResult:
        return _v1(self._reboot(self._indexed_route(hardware_id), hardware_id))

    # --- primitiva chování (jediná implementace pro v1 i v2) -----------------------------------

    def _provision(self, route: _Route, hardware_id: str) -> _Result:
        self._obtain(route, hardware_id)
        return _Result(OutcomeClass.ACCEPTED, message="Zařízení připojeno k simulátoru")

    def _deprovision(self, route: _Route, hardware_id: str) -> _Result:
        existed = self._fetch(route, hardware_id)[0] is not None
        try:
            # Stav JEDNOHO zařízení: nový klíč, jeho legacy předchůdce (jinak by se znovu zkopíroval) a index.
            _redis_client.delete(
                device_state_key(route.connection_id, hardware_id), device_state_key(None, hardware_id),
                hardware_index_key(hardware_id),
            )
        except redis.RedisError:
            pass
        return _Result(OutcomeClass.ACCEPTED, message="Zařízení odpojeno") if existed else _NOT_FOUND

    def _read(self, route: _Route, hardware_id: str, *, fresh: bool) -> "tuple[_VirtualDevice | None, str | None]":
        return _atomic(lambda: self._read_once(route, hardware_id, fresh=fresh))

    def _read_once(self, route: _Route, hardware_id: str, *, fresh: bool) -> "tuple[_VirtualDevice | None, str | None]":
        dev, blocked = self._fetch(route, hardware_id)
        if dev is None:
            return None, blocked
        # 8A-SCALE-1G: čtení zapisuje jen skutečnou změnu stavu (zpožděné potvrzení, převod starého záznamu).
        changed = self._apply_due(dev) or dev.__dict__.pop("_rewrite", False)
        if changed:
            self._store(route, dev)
        if fresh and blocked is None:
            dev.last_seen = _utcnow().isoformat()   # čas čtení se hlásí, neukládá
        return dev, blocked

    def query_gateway(self, context: AdapterContext, gateway_id, targets: Sequence[DeviceTarget], *,
                      fresh: bool = True) -> list[QueryResult]:
        """
        8A-SCALE-1G: stav všech zařízení gateway JEDNÍM MGET (zařízení + příznaky poruch prodejny / gateway). Zařízení,
        jehož stav se čtením mění (zpožděné potvrzení, převod starého záznamu) nebo jehož klíč chybí (legacy klíč),
        se přečte cestou `query()` s compare-and-set — výsledek je pro každý target shodný s `query()`.
        """
        if any(t.gateway_id is None or str(t.gateway_id) != str(gateway_id) for t in targets):
            raise ValueError("query_gateway: všechny targety musí ležet za zadanou gateway")
        if not targets:
            return []
        connection_id = context.provider_connection_id
        stores = sorted({str(t.store_id) for t in targets if t.store_id is not None})
        flag_keys = [gateway_offline_key(connection_id, gateway_id)] + [store_offline_key(connection_id, s) for s in stores]
        device_keys = [device_state_key(connection_id, t.hardware_id) for t in targets]
        try:
            values = _redis_client.mget(flag_keys + device_keys)
        except redis.RedisError:
            return self.query(context, targets, fresh=fresh)    # stejné chování jako čtení po zařízení
        gateway_offline = bool(values[0])
        offline_stores = {s for s, v in zip(stores, values[1:len(flag_keys)]) if v}
        now = _utcnow()
        results = []
        for target, raw in zip(targets, values[len(flag_keys):]):
            dev = _parse_device(raw, target.hardware_id)
            due = dev is not None and dev.pending_due_at and now >= datetime.fromisoformat(dev.pending_due_at)
            if dev is None or due or dev.__dict__.get("_rewrite"):
                results.extend(self.query(context, [target], fresh=fresh))
                continue
            blocked = "STORE" if target.store_id is not None and str(target.store_id) in offline_stores else (
                "GATEWAY" if gateway_offline else None)
            if fresh and blocked is None:
                dev.last_seen = now.isoformat()
            results.append(self._to_query_result(target, dev, blocked, fresh))
        return results

    def _identify(self, route: _Route, hardware_id: str) -> _Result:
        dev, blocked = self._fetch(route, hardware_id)
        if dev is None:
            return _NOT_FOUND
        if blocked:
            return _UNREACHABLE[blocked]
        return _Result(OutcomeClass.ACCEPTED, message="Zařízení bliká (simulováno)")

    def _reboot(self, route: _Route, hardware_id: str) -> _Result:
        return _atomic(lambda: self._reboot_once(route, hardware_id))

    def _reboot_once(self, route: _Route, hardware_id: str) -> _Result:
        dev, blocked = self._fetch(route, hardware_id)
        if dev is None:
            return _NOT_FOUND
        if blocked:
            return _UNREACHABLE[blocked]
        dev.online = True
        self._store(route, dev)
        return _Result(OutcomeClass.ACCEPTED, message="Zařízení restartováno (simulováno)")

    def _display(self, route: _Route, hardware_id: str, image_bytes: bytes, price: float | None) -> _Result:
        return _atomic(lambda: self._display_once(route, hardware_id, image_bytes, price))

    def _display_once(self, route: _Route, hardware_id: str, image_bytes: bytes, price: float | None) -> _Result:
        dev, blocked = self._obtain(route, hardware_id)

        # Dosažitelnost: prodejna > gateway > zařízení.
        if blocked:
            return _UNREACHABLE[blocked]
        if not dev.online:
            return _UNREACHABLE["DEVICE"]

        # Řízená failure injection. `always_fail` je trvalý režim (nic se nedekrementuje), ostatní
        # jsou počítadla, která se vyčerpají a zařízení se samo vrátí do normálu.
        if dev.always_fail:
            self._store(route, dev)
            return _Result(OutcomeClass.REJECTED_PERMANENT, "UPDATE_REJECTED", "Zařízení trvale odmítá aktualizace (simulováno: always_fail)")

        if dev.rate_limit_next_n_updates > 0:
            dev.rate_limit_next_n_updates -= 1
            self._store(route, dev)
            return _Result(
                OutcomeClass.RATE_LIMITED, "RATE_LIMITED",
                f"Provider omezuje požadavky (simulováno, zbývá {dev.rate_limit_next_n_updates})",
                retry_after=dev.rate_limit_retry_after,
            )

        if dev.fail_next_n_updates > 0:
            dev.fail_next_n_updates -= 1
            self._store(route, dev)
            return _Result(
                OutcomeClass.REJECTED_TRANSIENT, "UPDATE_REJECTED",
                f"Zařízení odmítlo aktualizaci (simulováno: fail_next_n_updates, zbývá {dev.fail_next_n_updates})",
            )

        if dev.force_next_update_failure:
            dev.force_next_update_failure = False
            self._store(route, dev)
            return _Result(OutcomeClass.REJECTED_TRANSIENT, "UPDATE_REJECTED", "Zařízení odmítlo aktualizaci (simulováno)")

        timed_out = dev.timeout_next_n_updates > 0
        if timed_out:
            dev.timeout_next_n_updates -= 1

        if not timed_out or dev.timeout_applies:
            if dev.pending_checksum != (checksum := hashlib.sha256(image_bytes).hexdigest()):
                dev.pending_checksum, dev.pending_fingerprint = checksum, content_fingerprint(image_bytes)
            dev.pending_price = price
            dev.update_in_flight = True
            dev.last_seen = _utcnow().isoformat()
            if dev.confirm_delay_seconds > 0:
                # Zpožděné potvrzení: obsah zůstane pending do uplynutí lhůty (viz _apply_due).
                dev.pending_due_at = (_utcnow() + timedelta(seconds=dev.confirm_delay_seconds)).isoformat()
            else:
                dev.pending_due_at = None
                # Simuluje EPD refresh — s danou pravděpodobností se pending ihned "vypálí" na displej.
                if random.random() <= dev.apply_probability:
                    self._apply_pending(dev)

        self._store(route, dev)
        if timed_out:
            # Volající odpověď nedostal: obsah se mohl i nemusel aplikovat — zjistí to až dotaz.
            return _Result(OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", "Odpověď zařízení nedorazila včas (simulováno) — výsledek není znám")
        return _Result(OutcomeClass.ACCEPTED, message="Příkaz přijat zařízením (odeslání potvrzeno, ne provedení)")

    # --- interní pomocná logika --------------------------------------------------------------

    @staticmethod
    def _apply_pending(dev: _VirtualDevice) -> None:
        """pending -> confirmed. S `readback_mismatch` se potvrdí JINÝ obsah, než byl odeslán."""
        if dev.readback_mismatch:
            dev.confirmed_checksum, dev.confirmed_fingerprint = _mismatch_evidence()
            dev.confirmed_price = None if dev.pending_price is None else round(dev.pending_price + 0.01, 2)
        else:
            dev.confirmed_checksum, dev.confirmed_fingerprint = dev.pending_checksum, dev.pending_fingerprint
            dev.confirmed_price = dev.pending_price
        dev.confirmed_at = _utcnow().isoformat()
        dev.pending_due_at = None
        dev.update_in_flight = False

    def _apply_due(self, dev: _VirtualDevice) -> bool:
        if dev.pending_due_at and _utcnow() >= datetime.fromisoformat(dev.pending_due_at):
            self._apply_pending(dev)
            return True
        return False

    @staticmethod
    def _displays_last_sent(dev: _VirtualDevice) -> bool:
        """Displej zobrazuje naposledy odeslaný obsah (nic nečeká a potvrzený obraz je ten odeslaný)."""
        return not dev.update_in_flight and dev.pending_checksum == dev.confirmed_checksum

    @staticmethod
    def _device_status(dev: _VirtualDevice, blocked: str | None = None) -> str:
        if blocked or not dev.online:
            return "OFFLINE"
        if dev.battery_percentage < settings.LOW_BATTERY_WARNING_THRESHOLD:
            return "LOW_BATTERY"
        if dev.update_in_flight:
            return "UPDATING"
        return "ONLINE"

    def _to_query_result(self, target: DeviceTarget, dev: "_VirtualDevice | None", blocked: str | None, fresh: bool) -> QueryResult:
        if dev is None:
            return QueryResult(
                target=target, outcome_class=OutcomeClass.REJECTED_PERMANENT, known=False, device_status="UNKNOWN",
                error_code="DEVICE_NOT_FOUND",
            )
        last_seen = datetime.fromisoformat(dev.last_seen) if dev.last_seen else None
        unreachable = blocked or (None if dev.online else "DEVICE")
        if unreachable:
            reason = _UNREACHABLE[unreachable]
            return QueryResult(
                target=target, outcome_class=OutcomeClass.UNREACHABLE, known=True, reachable=False,
                device_status="OFFLINE", battery_percentage=dev.battery_percentage, last_seen=last_seen,
                error_code=reason.error_code, message=reason.message,
            )
        content = None
        if fresh:
            # Jen čerstvý dotaz dokládá obsah — poslední známý stav (fresh=False) ho záměrně nenese.
            # Otisk se počítá z toho, co displej SKUTEČNĚ zobrazuje (potvrzený obraz), ne z odeslaného.
            checksum, fingerprint = _content_evidence(dev) or (None, None)
            content = ContentEvidence(
                checksum=checksum, content_fingerprint=fingerprint,
                confirmed_at=datetime.fromisoformat(dev.confirmed_at) if dev.confirmed_at else None,
                pending=dev.update_in_flight,
            )
        confirmed = content is not None and content.content_fingerprint is not None
        return QueryResult(
            target=target, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True,
            device_status=self._device_status(dev), battery_percentage=dev.battery_percentage,
            signal_strength=dev.signal_strength, last_seen=last_seen, content=content,
            confirmation_level=ConfirmationLevel.DISPLAY_CONFIRMED if confirmed else ConfirmationLevel.NONE,
        )

    def _to_status_result(self, dev: _VirtualDevice, blocked: str | None, fresh: bool) -> DeviceStatusResult:
        reachable = dev.online and not blocked
        reported_state = None
        if fresh and reachable:
            # Pouze `refresh_status` vrací reported_state — `get_status` (cache) záměrně ne.
            # 8A-SCALE-1G: simulátor obraz nedrží — potvrzený obsah dokládá checksum + otisk.
            reported_state = {
                "price": dev.confirmed_price,
                "checksum": dev.confirmed_checksum,
                "content_fingerprint": dev.confirmed_fingerprint,
                "confirmed_at": dev.confirmed_at,
                "in_sync": self._displays_last_sent(dev),
            }
        return DeviceStatusResult(
            status=self._device_status(dev, blocked),
            battery_percentage=dev.battery_percentage,
            signal_strength=dev.signal_strength if reachable else None,
            last_seen=dev.last_seen,
            reported_state=reported_state,
        )

    # --- řídicí API simulace (spec bod 4) ------------------------------------------------------
    # NENÍ součástí kontraktu adaptéru — volá se jen ze simulator control endpointů, seedů a testů.

    def get_virtual_display(self, hardware_id: str, *, connection_id=None, store_id=None, gateway_id=None) -> dict | None:
        route = _route(connection_id, store_id, gateway_id) if connection_id is not None else self._indexed_route(hardware_id)
        dev, blocked = self._fetch(route, hardware_id)
        if not dev:
            return None
        if self._apply_due(dev):
            self._store(route, dev)
        return {
            "battery_percentage": dev.battery_percentage,
            "signal_strength": dev.signal_strength,
            "online": dev.online,
            "last_seen": dev.last_seen,
            "pending_price": dev.pending_price,
            "confirmed_price": dev.confirmed_price,
            # 8A-SCALE-1G: místo obrazu checksum wire bajtů (obraz dohledá API v DB podle content_hash) + otisk.
            "confirmed_checksum": dev.confirmed_checksum,
            "confirmed_fingerprint": dev.confirmed_fingerprint,
            "in_sync": self._displays_last_sent(dev),
            "fail_next_n_updates": dev.fail_next_n_updates,
            "always_fail": dev.always_fail,
            "force_next_update_failure": dev.force_next_update_failure,
            "reachable": dev.online and not blocked,
            "unreachable_scope": blocked or (None if dev.online else "DEVICE"),
            "timeout_next_n_updates": dev.timeout_next_n_updates,
            "rate_limit_next_n_updates": dev.rate_limit_next_n_updates,
            "confirm_delay_seconds": dev.confirm_delay_seconds,
            "readback_mismatch": dev.readback_mismatch,
        }

    def get_pending_checksum(self, hardware_id: str, *, connection_id=None) -> str | None:
        """Checksum naposledy odeslaného obsahu, dokud ho displej nevykreslil; jinak None."""
        dev, _ = self._fetch(self._control_route(hardware_id, connection_id), hardware_id)
        return dev.pending_checksum if dev and dev.update_in_flight else None

    def _update(self, hardware_id: str, connection_id, **changes) -> None:
        route = self._control_route(hardware_id, connection_id)

        def once() -> None:
            dev, _ = self._obtain(route, hardware_id)
            for name, value in changes.items():
                setattr(dev, name, value)
            self._store(route, dev)

        _atomic(once)

    def set_online(self, hardware_id: str, online: bool, *, connection_id=None) -> None:
        self._update(hardware_id, connection_id, online=online)

    def set_battery(self, hardware_id: str, percentage: int, *, connection_id=None) -> None:
        self._update(hardware_id, connection_id, battery_percentage=max(0, min(100, percentage)))

    def set_signal_strength(self, hardware_id: str, rssi: int, *, connection_id=None) -> None:
        self._update(hardware_id, connection_id, signal_strength=rssi)

    def force_next_update_failure(self, hardware_id: str, *, connection_id=None) -> None:
        """Zachováno pro zpětnou kompatibilitu — ekvivalent set_fail_next_n_updates(hw_id, 1)."""
        self._update(hardware_id, connection_id, force_next_update_failure=True)

    def set_fail_next_n_updates(self, hardware_id: str, n: int, *, connection_id=None) -> None:
        """Dočasné selhání: příštích `n` aktualizací selže (REJECTED_TRANSIENT), pak návrat do normálu."""
        self._update(hardware_id, connection_id, fail_next_n_updates=max(0, n))

    def set_always_fail(self, hardware_id: str, enabled: bool, *, connection_id=None) -> None:
        """Trvalé odmítnutí (REJECTED_PERMANENT) všech aktualizací, dokud se nevypne."""
        self._update(hardware_id, connection_id, always_fail=enabled)

    def set_timeout_next_n_updates(self, hardware_id: str, n: int, *, applies: bool = True, connection_id=None) -> None:
        """Příštích `n` aktualizací skončí UNKNOWN_OUTCOME; s `applies` se obsah přesto aplikuje."""
        self._update(hardware_id, connection_id, timeout_next_n_updates=max(0, n), timeout_applies=applies)

    def set_rate_limit_next_n_updates(self, hardware_id: str, n: int, *, retry_after: float = 30.0, connection_id=None) -> None:
        self._update(hardware_id, connection_id, rate_limit_next_n_updates=max(0, n), rate_limit_retry_after=max(0.0, retry_after))

    def set_confirm_delay(self, hardware_id: str, seconds: float, *, connection_id=None) -> None:
        """Zpožděné potvrzení: přijatý obsah zůstane pending `seconds` sekund (0 = vypnuto)."""
        self._update(hardware_id, connection_id, confirm_delay_seconds=max(0.0, seconds))

    def set_readback_mismatch(self, hardware_id: str, enabled: bool, *, connection_id=None) -> None:
        """Přijaté aktualizace se potvrdí s JINÝM obsahem, než byl odeslán."""
        self._update(hardware_id, connection_id, readback_mismatch=enabled)

    def clear_failure_injection(self, hardware_id: str, *, connection_id=None) -> None:
        """Vrátí zařízení do normálního režimu — zruší všechny poruchy aktualizací najednou."""
        self._update(
            hardware_id, connection_id, force_next_update_failure=False, fail_next_n_updates=0, always_fail=False,
            timeout_next_n_updates=0, timeout_applies=True, rate_limit_next_n_updates=0, confirm_delay_seconds=0.0,
            readback_mismatch=False,
        )

    def set_apply_probability(self, hardware_id: str, probability: float, *, connection_id=None) -> None:
        """probability=0 => obsah vždy zůstane jen 'pending' (OUT_OF_SYNC), dokud se nepotvrdí jinak."""
        self._update(hardware_id, connection_id, apply_probability=max(0.0, min(1.0, probability)))

    def force_apply_pending(self, hardware_id: str, *, connection_id=None) -> None:
        """Ručně 'dožene' pending -> confirmed, simuluje pozdější úspěšný EPD refresh."""
        route = self._control_route(hardware_id, connection_id)

        def once() -> None:
            dev, _ = self._fetch(route, hardware_id)
            if dev and dev.pending_checksum is not None:
                self._apply_pending(dev)
                self._store(route, dev)

        _atomic(once)

    # Domény poruch nad zařízením — klíč nese connection, takže tenant nemůže zasáhnout cizí prodejnu.

    @staticmethod
    def _set_flag(key: str, offline: bool) -> None:
        if offline:
            _redis_client.set(key, "1")
        else:
            _redis_client.delete(key)

    def set_store_online(self, connection_id, store_id, online: bool) -> None:
        self._set_flag(store_offline_key(connection_id, store_id), not online)

    def set_gateway_online(self, connection_id, gateway_id, online: bool) -> None:
        self._set_flag(gateway_offline_key(connection_id, gateway_id), not online)

    def set_gateway_latency(self, connection_id, gateway_id, latency_ms: int) -> None:
        """8A-2B-8: simulovaná odezva gateway (ms); 0 = bez zpoždění. Projeví se v observe_health i u příkazů."""
        key = gateway_latency_key(connection_id, gateway_id)
        if latency_ms > 0:
            _redis_client.set(key, str(int(latency_ms)))
        else:
            _redis_client.delete(key)

    def is_store_online(self, connection_id, store_id) -> bool:
        return not _redis_client.exists(store_offline_key(connection_id, store_id))

    def is_gateway_online(self, connection_id, gateway_id) -> bool:
        return not _redis_client.exists(gateway_offline_key(connection_id, gateway_id))
