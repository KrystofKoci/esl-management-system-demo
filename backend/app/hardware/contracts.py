"""
8A-2B-2: Adapter Contract v2 — vendor-neutrální kontrakt mezi business službami a hardware adaptéry.

    business služby  ->  hardware kontrakt (tento modul)  ->  implementace adaptéru

Adaptér je JEN KÓD (žádná DB entita): reviewovaná, otestovaná, nasazená třída. Perzistentní
konfigurace je `ESLProviderConnection`, konektivita `Gateway` (viz app/models/hardware.py).

Zásady kontraktu:
- KONTEXT je explicitní. Adaptér dostane už autorizovaný a rozřešený `AdapterContext` +
  `DeviceTarget`; sám se neptá aplikačních tabulek, neřeší vlastnictví tenant/store, nečte tajemství
  z DB a nezná ceny, kampaně ani šablony.
- BATCH FIRST. `submit()` i `query()` berou sekvenci a vrací právě jeden výsledek na položku ve
  stejném pořadí. Adaptér, jehož provider dávky neumí, je zpracuje po jedné.
- ASYNC READY. `ACCEPTED` (provider/gateway/zařízení příkaz přijalo, případně s
  `provider_operation_id`) NENÍ `CONFIRMED` (fyzické provedení je doložené). Sílu důkazu nese
  `ConfirmationLevel`.
- VÝSLEDEK VOLÁNÍ != STAV OPERACE. `OutcomeClass` říká, co provider/transport odpověděl na TOTO
  volání. Perzistentní stavový automat operací (HardwareOperation, 2B-6) tu záměrně není — např.
  `UNKNOWN_OUTCOME` si až 2B-6 přeloží na "je nutné ověřit".
- BEZ STAVU NA INSTANCI. Adaptéry jsou v registry singletony sdílené mezi requesty a vlákny;
  každý Celery worker je navíc samostatný proces s vlastní instancí. Implementace proto nesmí na
  `self` držet nic z kontextu volání (tenant, prodejna, credentials, correlation id) a paměť
  procesu nikdy není zdroj pravdy.
- `encode()` je ČISTÁ funkce: žádná síť, DB, Redis ani mutace vstupu.

Volitelné operace (`observe_health`, `discover`, `parse_callback`) mají výchozí implementaci, která
vyhodí `OperationNotSupported`; adaptér je deklaruje v `ProviderCapabilities` a přepíše, až je umí.
"""
from __future__ import annotations

import enum
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Any, Mapping, Sequence
import uuid

CONTRACT_VERSION = 2
CAPABILITY_SCHEMA_VERSION = 1

_ADAPTER_KEY_RE = re.compile(r"^[a-z][a-z0-9_]{1,49}$")
# Rozšíření mimo stabilní jádro: jmenný prostor "x.<adapter_key>.<název>", jen skalární hodnoty.
_EXTENSION_KEY_RE = re.compile(r"^x\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
_SCALARS = (str, int, float, bool, type(None))


class OutcomeClass(str, enum.Enum):
    """Co provider/transport odpověděl na jedno volání adaptéru."""
    ACCEPTED = "ACCEPTED"                      # přijato, fyzické provedení zatím nedoloženo
    CONFIRMED = "CONFIRMED"                    # provedení doloženo (viz confirmation_level)
    REJECTED_PERMANENT = "REJECTED_PERMANENT"  # opakování beze změny požadavku nepomůže
    REJECTED_TRANSIENT = "REJECTED_TRANSIENT"  # dočasné odmítnutí / chyba transportu
    UNREACHABLE = "UNREACHABLE"                # zařízení/gateway/provider není dosažitelný
    RATE_LIMITED = "RATE_LIMITED"              # viz retry_after
    AUTH_FAILED = "AUTH_FAILED"                # neplatné/odvolané přihlašovací údaje
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"        # požadavek mohl dorazit, výsledek je nejistý


SUCCESS_OUTCOMES = frozenset({OutcomeClass.ACCEPTED, OutcomeClass.CONFIRMED})


class ConfirmationLevel(str, enum.Enum):
    """Jak silný důkaz o provedení adaptér má. Seřazeno od nejslabšího (viz `rank`)."""
    NONE = "NONE"
    PROVIDER_ACCEPTED = "PROVIDER_ACCEPTED"
    GATEWAY_ACCEPTED = "GATEWAY_ACCEPTED"
    DEVICE_ACKNOWLEDGED = "DEVICE_ACKNOWLEDGED"
    DISPLAY_CONFIRMED = "DISPLAY_CONFIRMED"

    @property
    def rank(self) -> int:
        return _CONFIRMATION_ORDER.index(self)


_CONFIRMATION_ORDER = tuple(ConfirmationLevel)


class OperationKind(str, enum.Enum):
    """Fyzický záměr. PROVISION/DEPROVISION nahrazují v1 connect/disconnect."""
    PROVISION = "PROVISION"
    DEPROVISION = "DEPROVISION"
    DISPLAY_UPDATE = "DISPLAY_UPDATE"
    IDENTIFY = "IDENTIFY"
    REBOOT = "REBOOT"
    FIRMWARE_UPDATE = "FIRMWARE_UPDATE"


class OperationNotSupported(NotImplementedError):
    """Volitelná operace kontraktu, kterou adaptér nedeklaruje."""


def _frozen_scalars(name: str, value: Mapping[str, Any] | None) -> Mapping[str, Any]:
    data = dict(value or {})
    for key, item in data.items():
        if not isinstance(key, str) or not isinstance(item, _SCALARS):
            raise ValueError(f"{name}: povoleny jsou jen řetězcové klíče a skalární hodnoty (klíč {key!r})")
    return MappingProxyType(data)


# ------------------------------------------------------------------------------------------ kontext

class SecretHandle:
    """Rozřešené tajemství předané adaptéru. Nikdy se nevypíše (repr/str) ani neserializuje."""

    __slots__ = ("_value",)

    def __init__(self, value: str):
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "SecretHandle(***)"

    __str__ = __repr__

    def __reduce__(self):
        raise TypeError("SecretHandle se neserializuje")


@dataclass(frozen=True, slots=True)
class AdapterContext:
    """
    Routing a bezpečnostní kontext JEDNOHO volání adaptéru na úrovni tenantu a provider connection.
    Neměnný. Prodejna, gateway a zařízení jsou na `DeviceTarget` — tenant-wide connection obsluhuje
    v jedné dávce zařízení z více prodejen.

    Přechodný stav (do backfillu v 2B-3): zařízení bez `ESLProviderConnection` mají
    `provider_connection_id=None`, `connection_mode=None` a `legacy=True`
    (viz app/hardware/compat.py::build_legacy_adapter_context).
    """
    tenant_id: uuid.UUID
    adapter_key: str
    provider_connection_id: uuid.UUID | None = None
    connection_mode: str | None = None
    connection_config: Mapping[str, Any] = field(default_factory=dict)
    credentials: SecretHandle | None = field(default=None, repr=False)
    correlation_id: str | None = None
    legacy: bool = False

    def __post_init__(self):
        if not isinstance(self.tenant_id, uuid.UUID):
            raise ValueError("AdapterContext.tenant_id je povinné UUID")
        if not _ADAPTER_KEY_RE.match(self.adapter_key or ""):
            raise ValueError(f"AdapterContext.adapter_key není platný klíč adaptéru: {self.adapter_key!r}")
        if self.credentials is not None and not isinstance(self.credentials, SecretHandle):
            raise ValueError("AdapterContext.credentials musí být SecretHandle")
        if not self.legacy and self.provider_connection_id is None:
            raise ValueError("AdapterContext bez provider_connection_id je přípustný jen jako legacy")
        object.__setattr__(self, "connection_config", MappingProxyType(dict(self.connection_config)))


@dataclass(frozen=True, slots=True)
class DeviceModelInfo:
    """Technické parametry modelu potřebné pro encode (budoucí řádek esl_device_models)."""
    display_width: int
    display_height: int
    color_palette: tuple[str, ...] = ()
    render_format: str | None = None


@dataclass(frozen=True, slots=True)
class DeviceTarget:
    """Jedno adresované zařízení — technická identita, žádná business data."""
    hardware_id: str
    device_id: uuid.UUID | None = None
    external_device_id: str | None = None
    store_id: uuid.UUID | None = None
    gateway_id: uuid.UUID | None = None
    model: DeviceModelInfo | None = None

    def __post_init__(self):
        if not self.hardware_id:
            raise ValueError("DeviceTarget.hardware_id je povinné")


# ------------------------------------------------------------------------------------- schopnosti

@dataclass(frozen=True, slots=True)
class RateLimitDeclaration:
    max_requests_per_minute: int | None = None
    max_concurrent_requests: int | None = None


@dataclass(frozen=True, slots=True)
class ProviderCapabilities:
    """
    Deklarace schopností providera — fakt o KÓDU adaptéru (vrací `describe()`), nikam se nezapisuje.
    Stabilní typované jádro + verzované `extensions` ("x.<adapter_key>.<název>" -> skalár), takže
    nová schopnost nevyžaduje rozbití rozhraní. Schopnosti konkrétního zařízení/modelu/gateway sem
    nepatří (ty ponesou DeviceModel / Gateway v pozdějších ticketech).
    """
    supports_batch_submit: bool           # provider umí víc požadavků v JEDNOM nativním volání
    supports_async_operations: bool       # dokončení přichází později (202 + dotaz/callback)
    supports_operation_id: bool           # vrací provider_operation_id
    supports_idempotency_key: bool        # respektuje idempotency_key
    supports_status_query: bool           # query()
    supports_readback: bool               # query() umí doložit skutečně zobrazený obsah
    supports_webhooks: bool               # parse_callback()
    supports_discovery: bool              # discover()
    supports_health_observation: bool     # observe_health()
    max_confirmation_level: ConfirmationLevel
    supported_operations: frozenset[OperationKind]
    supported_payload_formats: tuple[str, ...]
    max_batch_size: int | None = None     # limit nativní dávky; None = bez deklarovaného limitu
    rate_limit: RateLimitDeclaration | None = None
    extensions: Mapping[str, Any] = field(default_factory=dict)
    schema_version: int = CAPABILITY_SCHEMA_VERSION
    # 8A-2B-4: co adaptér potřebuje od ESLProviderConnection (správa podle toho validuje konfiguraci).
    supported_connection_modes: tuple[str, ...] = ()
    requires_credentials: bool = False
    # 8A-2B-10: vendor encoder render pipeline (app/hardware/encoding.py), který adaptér vydá metodou
    # `wire_encoder()`. None = adaptér wire artefakty předem nevyrábí (kóduje `encode()` při odeslání).
    encoder_key: str | None = None
    encoder_version: str | None = None
    # 8A-2B-9B: encoder kóduje z PANEL rastru (paleta a orientace panelu) -> pipeline PANEL artefakt vyrobí.
    encoder_consumes_panel: bool = False
    # 8A-SCALE-1F: adaptér smí být volán SOUBĚŽNĚ z více vláken jednoho procesu (submit / query / observe_health):
    # nedrží mezi voláními měnitelný stav instance ani modulu, sdílený klient (HTTP session, SDK) je thread-safe
    # nebo si ho bere z poolu. Výchozí False = platforma jeho operace provádí v procesech (fronta hardware_serial),
    # nikdy ve vláknech. Deklarace je fakt o kódu adaptéru — viz DEVELOPMENT/ESL-HARDWARE.md.
    thread_safe: bool = False
    # 8A-SCALE-1G: hromadné čtení stavu po bráně — `query_gateway()` vrátí stav všech zařízení jedné gateway JEDNÍM
    # voláním providera (poll velkých sítí čte po bránách, ne po zařízeních). Bez schopnosti platforma čte po zařízení
    # (`query()`). `max_gateway_query_size` = nejvíc zařízení v jednom volání (None = bez deklarovaného limitu; poll
    # pak bránu rozdělí na víc volání).
    supports_gateway_query: bool = False
    max_gateway_query_size: int | None = None

    def __post_init__(self):
        flags = ("supports_batch_submit", "supports_async_operations", "supports_operation_id",
                 "supports_idempotency_key", "supports_status_query", "supports_readback", "supports_webhooks",
                 "supports_discovery", "supports_health_observation", "supports_gateway_query")
        for name in flags:
            if not isinstance(getattr(self, name), bool):
                raise ValueError(f"ProviderCapabilities.{name} musí být bool")
        if not isinstance(self.max_confirmation_level, ConfirmationLevel):
            raise ValueError("ProviderCapabilities.max_confirmation_level musí být ConfirmationLevel")
        if not all(isinstance(op, OperationKind) for op in self.supported_operations):
            raise ValueError("ProviderCapabilities.supported_operations smí obsahovat jen OperationKind")
        if self.max_batch_size is not None and self.max_batch_size < 1:
            raise ValueError("ProviderCapabilities.max_batch_size musí být >= 1 nebo None")
        if self.supports_readback and not self.supports_status_query:
            raise ValueError("ProviderCapabilities: supports_readback vyžaduje supports_status_query")
        if self.supports_gateway_query and not self.supports_status_query:
            raise ValueError("ProviderCapabilities: supports_gateway_query vyžaduje supports_status_query")
        if self.max_gateway_query_size is not None and (not self.supports_gateway_query or self.max_gateway_query_size < 1):
            raise ValueError("ProviderCapabilities.max_gateway_query_size: jen se supports_gateway_query a >= 1")
        if (self.encoder_key is None) != (self.encoder_version is None):
            raise ValueError("ProviderCapabilities: encoder_key a encoder_version se deklarují spolu")
        if self.schema_version != CAPABILITY_SCHEMA_VERSION:
            raise ValueError(f"ProviderCapabilities.schema_version {self.schema_version} není podporována")
        extensions = _frozen_scalars("ProviderCapabilities.extensions", self.extensions)
        for key in extensions:
            if not _EXTENSION_KEY_RE.match(key):
                raise ValueError(f"ProviderCapabilities.extensions: klíč {key!r} není ve tvaru x.<adapter>.<název>")
        object.__setattr__(self, "supported_operations", frozenset(self.supported_operations))
        object.__setattr__(self, "supported_payload_formats", tuple(self.supported_payload_formats))
        object.__setattr__(self, "extensions", extensions)
        object.__setattr__(self, "supported_connection_modes", tuple(self.supported_connection_modes))

    def supports(self, kind: OperationKind) -> bool:
        return kind in self.supported_operations


@dataclass(frozen=True, slots=True)
class AdapterDescriptor:
    adapter_key: str
    display_name: str
    capabilities: ProviderCapabilities
    contract_version: int = CONTRACT_VERSION

    def __post_init__(self):
        if not _ADAPTER_KEY_RE.match(self.adapter_key or ""):
            raise ValueError(f"AdapterDescriptor.adapter_key není platný klíč adaptéru: {self.adapter_key!r}")


# ------------------------------------------------------------------------------------------ encode

@dataclass(frozen=True, slots=True)
class CanonicalImage:
    """Kanonický render z core (render_service) — vstup vendor encode."""
    data: bytes
    format: str
    width: int
    height: int


@dataclass(frozen=True, slots=True)
class EncodedPayload:
    """Wire-kompatibilní obsah pro konkrétního providera. `checksum` = SHA-256 hex nad `data`."""
    data: bytes = field(repr=False)
    format: str
    checksum: str


# ------------------------------------------------------------------------------------------ submit

@dataclass(frozen=True, slots=True)
class SubmitRequest:
    """
    Jeden fyzický záměr. `request_id` je korelační ID TOHOTO volání — není to trvalé ID operace
    (to přinese HardwareOperation v 2B-6); `idempotency_key` je None, dokud trvalá operace neexistuje.

    `content_fingerprint` je normalizovaný otisk kanonického obsahu (prostor jádra, ne wire).
    `content_attributes` jsou neprůhledné, netajné popisky definované volajícím. Adaptér je
    neinterpretuje a NEJSOU potvrzením obsahu — to nese jen `ContentEvidence.content_fingerprint`.
    """
    request_id: str
    kind: OperationKind
    target: DeviceTarget
    payload: EncodedPayload | None = None
    content_fingerprint: str | None = None
    content_attributes: Mapping[str, Any] = field(default_factory=dict)
    parameters: Mapping[str, Any] = field(default_factory=dict)
    idempotency_key: str | None = None
    deadline: datetime | None = None

    def __post_init__(self):
        if not self.request_id:
            raise ValueError("SubmitRequest.request_id je povinné")
        if not isinstance(self.kind, OperationKind):
            raise ValueError("SubmitRequest.kind musí být OperationKind")
        if self.kind is OperationKind.DISPLAY_UPDATE and self.payload is None:
            raise ValueError("SubmitRequest: DISPLAY_UPDATE vyžaduje payload")
        object.__setattr__(self, "content_attributes", _frozen_scalars("SubmitRequest.content_attributes", self.content_attributes))
        object.__setattr__(self, "parameters", _frozen_scalars("SubmitRequest.parameters", self.parameters))


@dataclass(frozen=True, slots=True)
class SubmitOutcome:
    """
    Normalizovaný výsledek jednoho `SubmitRequest`. `error_code` je strojový kód adaptéru, `message`
    bezpečný text pro člověka — nikdy tajemství ani surová odpověď providera.
    """
    request_id: str
    outcome_class: OutcomeClass
    confirmation_level: ConfirmationLevel = ConfirmationLevel.NONE
    error_code: str | None = None
    message: str = ""
    retry_after: float | None = None  # sekundy
    provider_operation_id: str | None = None
    evidence: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not isinstance(self.outcome_class, OutcomeClass) or not isinstance(self.confirmation_level, ConfirmationLevel):
            raise ValueError("SubmitOutcome: outcome_class/confirmation_level musí být typované výčty")
        if self.accepted:
            if self.error_code is not None:
                raise ValueError("SubmitOutcome: úspěšný výsledek nesmí nést error_code")
            if self.outcome_class is OutcomeClass.CONFIRMED and self.confirmation_level is ConfirmationLevel.NONE:
                raise ValueError("SubmitOutcome: CONFIRMED vyžaduje confirmation_level")
        elif self.confirmation_level is not ConfirmationLevel.NONE:
            raise ValueError("SubmitOutcome: neúspěšný výsledek nesmí tvrdit potvrzení")
        if self.retry_after is not None and self.retry_after < 0:
            raise ValueError("SubmitOutcome.retry_after nesmí být záporné")
        object.__setattr__(self, "evidence", _frozen_scalars("SubmitOutcome.evidence", self.evidence))

    @property
    def accepted(self) -> bool:
        """Příkaz byl přijat (ACCEPTED/CONFIRMED). Neříká nic o fyzickém provedení."""
        return self.outcome_class in SUCCESS_OUTCOMES


# ------------------------------------------------------------------------------------------- query

@dataclass(frozen=True, slots=True)
class ContentEvidence:
    """
    Důkaz o obsahu, který zařízení POTVRZENĚ zobrazuje (readback).

    Dva různé prostory otisků, které se nikdy nemíchají:
    - `content_fingerprint` — NORMALIZOVANÝ otisk v prostoru jádra (app/hardware/content_fingerprint.py),
      přímo srovnatelný s `SubmitRequest.content_fingerprint` / `ESLDevice.desired_fingerprint`.
      Adaptér ho vyplní JEN tehdy, když ho umí doložit ze skutečně zobrazeného obsahu; jinak None.
      Jediný údaj, ze kterého smí vzniknout `confirmed_fingerprint`.
    - `checksum` — SHA-256 hex wire/vendor payloadu (prostor `EncodedPayload.checksum`). Diagnostika
      adaptéru, s desired otiskem se neporovnává.
    """
    checksum: str | None = None
    confirmed_at: datetime | None = None  # kdy zařízení obsah vykreslilo (čas zařízení/providera)
    pending: bool | None = None  # True = zařízení má přijatý obsah, který ještě nevykreslilo
    attributes: Mapping[str, Any] = field(default_factory=dict)  # echo SubmitRequest.content_attributes
    content_fingerprint: str | None = None

    def __post_init__(self):
        object.__setattr__(self, "attributes", _frozen_scalars("ContentEvidence.attributes", self.attributes))


@dataclass(frozen=True, slots=True)
class QueryResult:
    """
    Normalizovaný technický stav jednoho zařízení. `outcome_class` popisuje samotný dotaz
    (CONFIRMED = stav zjištěn; jinak proč ne). `content` je vyplněný jen u čerstvého dotazu
    na dosažitelné zařízení — poslední známý stav z cache nesmí sloužit jako potvrzení obsahu.
    """
    target: DeviceTarget
    outcome_class: OutcomeClass
    known: bool                      # provider zařízení zná
    reachable: bool | None = None
    device_status: str | None = None  # ONLINE | OFFLINE | LOW_BATTERY | ERROR | UPDATING | UNKNOWN
    battery_percentage: int | None = None
    battery_voltage: float | None = None
    signal_strength: int | None = None
    firmware_version: str | None = None
    last_seen: datetime | None = None
    content: ContentEvidence | None = None
    confirmation_level: ConfirmationLevel = ConfirmationLevel.NONE
    error_code: str | None = None
    message: str = ""
    retry_after: float | None = None


@dataclass(frozen=True, slots=True)
class HealthObservation:
    """Pozorovaný stav konektivity (provider / gateway). 8A-2B-8: zdroj pro app/hardware/health.py; adaptér
    vrací JEDNO pozorování na gateway (ne na zařízení) a nikdy v něm nesmí být tajemství."""
    reachable: bool
    gateway_id: uuid.UUID | None = None
    status: str | None = None
    observed_at: datetime | None = None
    message: str = ""
    latency_ms: int | None = None
    metrics: Mapping[str, Any] | None = None
    firmware_version: str | None = None
    reported_capabilities: Mapping[str, Any] | None = None
    error_code: str | None = None      # normalizovaný kód nedostupnosti (GATEWAY_UNREACHABLE, STORE_UNREACHABLE, ...)


# ---------------------------------------------------------------------------------------- kontrakt

class ESLAdapterV2(ABC):
    """Vendor-neutrální kontrakt. Implementace nesmí na `self` držet stav volání (viz docstring modulu)."""

    @abstractmethod
    def describe(self) -> AdapterDescriptor:
        """Stabilní klíč adaptéru + deklarace schopností. Bez I/O, deterministické."""

    @abstractmethod
    def encode(self, image: CanonicalImage, model: DeviceModelInfo | None = None) -> EncodedPayload:
        """Kanonický render -> wire payload. ČISTÁ funkce (žádná síť/DB/Redis, vstup se nemění)."""

    @abstractmethod
    def submit(self, context: AdapterContext, requests: Sequence[SubmitRequest]) -> list[SubmitOutcome]:
        """
        Odešle záměry. Vrací PRÁVĚ JEDEN výsledek na požadavek, ve stejném pořadí, se stejným
        `request_id`. Očekávatelná selhání (offline, odmítnutí, rate limit, auth) se vrací jako
        `SubmitOutcome`, nevyhazují se. Nepodporovaný `kind` = REJECTED_PERMANENT / NOT_SUPPORTED.
        """

    @abstractmethod
    def query(self, context: AdapterContext, targets: Sequence[DeviceTarget], *, fresh: bool = True) -> list[QueryResult]:
        """
        Technický stav zařízení, jeden výsledek na target ve stejném pořadí. `fresh=True` vynutí
        nezávislé čtení (readback) — jediný zdroj, ze kterého smí vzniknout potvrzení obsahu.
        """

    def query_gateway(self, context: AdapterContext, gateway_id: uuid.UUID, targets: Sequence[DeviceTarget], *,
                      fresh: bool = True) -> list[QueryResult]:
        """
        8A-SCALE-1G (jen se `supports_gateway_query`): stav VŠECH zařízení jedné gateway jedním voláním providera.
        Provider vrací stav celé gateway; adaptér ho zarovná na `targets` — PRÁVĚ JEDEN výsledek na target ve
        stejném pořadí, sémanticky shodný s tím, co by pro target vrátil `query()` (stejné outcome_class, chybové
        kódy, `content` jen u `fresh=True`). Zařízení, které gateway nehlásí, je `known=False` / DEVICE_NOT_FOUND.
        Všechny targety musí ležet za `gateway_id` (jinak ValueError — nic se nečte). Nejvýš
        `max_gateway_query_size` targetů. Nedostupná gateway / prodejna = výsledek nedostupnosti u každého targetu.
        """
        raise OperationNotSupported("query_gateway")

    def wire_encoder(self):
        """8A-2B-10: vendor encoder (app.hardware.encoding.WireEncoder) deklarovaný v capabilities, nebo None."""
        return None

    def validate_connection_config(self, connection_mode: str, config: Mapping[str, Any], endpoint: str | None) -> list[str]:
        """Adaptérově specifická kontrola konfigurace connection. ČISTÁ funkce (žádné I/O); vrací
        seznam bezpečných chybových zpráv, prázdný = v pořádku. Režim connection ověřuje správa proti
        `supported_connection_modes`."""
        return []

    def observe_health(self, context: AdapterContext, gateway_ids: Sequence[uuid.UUID] = (), *,
                       stores: Mapping[uuid.UUID, uuid.UUID] | None = None) -> list[HealthObservation]:
        """Read-only stav gateway (bez vedlejších účinků, bez oslovení zařízení). `stores` = nápověda trasy
        gateway_id -> store_id pro providery, kteří dostupnost řeší po prodejnách; adaptér ji smí ignorovat."""
        raise OperationNotSupported("observe_health")

    def discover(self, context: AdapterContext, *, store_id: uuid.UUID | None = None) -> list[DeviceTarget]:
        raise OperationNotSupported("discover")

    def parse_callback(self, context: AdapterContext, headers: Mapping[str, str], body: bytes) -> list[SubmitOutcome]:
        raise OperationNotSupported("parse_callback")
