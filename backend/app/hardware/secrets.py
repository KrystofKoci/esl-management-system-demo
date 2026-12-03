"""
8A-2B-4: abstrakce nad úložištěm tajemství pro budoucí fyzické providery.

`ESLProviderConnection.credential_ref` je jen NEPRŮHLEDNÝ ODKAZ — nikdy hodnota tajemství. Hodnotu
z odkazu umí získat výhradně `SecretResolver` vybraný SERVEREM (ne uživatelem): adaptér nečte DB ani
proměnné prostředí podle jména z požadavku. Výsledek je `SecretHandle` (app/hardware/contracts.py),
který se nevypíše, neserializuje a žije jen po dobu jednoho AdapterContextu.

Produkční backend (Vault / cloud KMS / ...) ZATÍM NENÍ VYBRÁN. Výchozí `UnconfiguredSecretResolver`
proto žádný odkaz nerozřeší a selže řízenou chybou — connection s credential_ref tak nejde povolit
ani použít, dokud nasazení resolver nedodá (`set_secret_resolver`). Chybové zprávy nikdy neobsahují
odkaz ani hodnotu.
"""
import hashlib
import hmac
import logging
import time
import uuid
from typing import Protocol

from app.core.config import settings
from app.hardware.contracts import SecretHandle


_events = logging.getLogger("security.event")


class SecretResolutionError(Exception):
    """Odkaz na tajemství nelze rozřešit. Zpráva je bezpečná (bez odkazu i hodnoty)."""


class SecretStoreNotConfigured(SecretResolutionError):
    def __init__(self):
        super().__init__("Úložiště tajemství není nakonfigurováno")


class SecretReferenceUnavailable(SecretResolutionError):
    def __init__(self):
        super().__init__("Odkaz na přihlašovací údaje nelze rozřešit")


class SecretResolver(Protocol):
    def resolve(self, reference: str, *, tenant_id: uuid.UUID) -> SecretHandle:
        """Hodnota pro odkaz, nebo `SecretResolutionError`."""

    def exists(self, reference: str, *, tenant_id: uuid.UUID) -> bool:
        """Jde odkaz rozřešit? Bez vyzrazení hodnoty."""


class UnconfiguredSecretResolver:
    """Výchozí stav: žádný backend. Bez credential_ref vše funguje; s ním nic neprojde."""

    def resolve(self, reference: str, *, tenant_id: uuid.UUID) -> SecretHandle:
        raise SecretStoreNotConfigured()

    def exists(self, reference: str, *, tenant_id: uuid.UUID) -> bool:
        return False


class DevSecretResolver(UnconfiguredSecretResolver):
    """
    8A-2B-11: resolver pro VÝVOJ, testy a E2E (simulátor) — nikdy pro produkci. Odkaz tvaru `dev:<název>` rozřeší
    na tajemství odvozené (HMAC-SHA256) z JWT_SECRET_KEY, tenantu a odkazu: nic se neukládá, stejný odkaz dá ve
    všech procesech téhož nasazení stejnou hodnotu. Jakýkoliv jiný odkaz se chová přesně jako bez backendu
    (`SecretStoreNotConfigured`). Slouží podpisu callbacků simulátoru (inbox).
    """
    PREFIX = "dev:"

    def resolve(self, reference: str, *, tenant_id: uuid.UUID) -> SecretHandle:
        if not reference.startswith(self.PREFIX):
            raise SecretStoreNotConfigured()
        key = settings.JWT_SECRET_KEY.encode("utf-8")
        return SecretHandle(hmac.new(key, f"{tenant_id}:{reference}".encode("utf-8"), hashlib.sha256).hexdigest())

    def exists(self, reference: str, *, tenant_id: uuid.UUID) -> bool:
        return reference.startswith(self.PREFIX)


def default_resolver() -> SecretResolver:
    """Vývojová prostředí (stejný allowlist jako ovládání simulátoru) dostanou `DevSecretResolver`; všude jinde
    — tedy i v production a v jakémkoliv neznámém prostředí — zůstává `UnconfiguredSecretResolver`."""
    if settings.ENVIRONMENT.strip().lower() in ("development", "test", "e2e"):
        return DevSecretResolver()
    return UnconfiguredSecretResolver()


_resolver: SecretResolver = default_resolver()


class _AuditedResolver:
    """8A-2B-12A: každý přístup k tajemství (rozřešení `credential_ref`) jde do proudu bezpečnostních událostí pro
    SIEM jako CREDENTIAL_ACCESSED — bez odkazu i bez hodnoty, jen tenant a výsledek. Nejvýš jednou za hodinu na
    (tenant, výsledek) a proces: fyzický provider řeší tajemství při každé operaci a řádek na operaci by log zahltil.
    Do auditu (DB) se přístup NEzapisuje — rozřešení běží v hot path workeru; změnu odkazu audituje API."""
    _INTERVAL = 3600.0

    def __init__(self, inner: SecretResolver):
        self._inner, self._seen = inner, {}

    def _note(self, tenant_id: uuid.UUID, outcome: str) -> None:
        now, key = time.monotonic(), (tenant_id, outcome)
        if now - self._seen.get(key, float("-inf")) < self._INTERVAL:
            return
        self._seen[key] = now
        _events.log(logging.INFO if outcome == "success" else logging.WARNING, "CREDENTIAL_ACCESSED", extra={
            "schema": 1, "category": "SECURITY", "event": "CREDENTIAL_ACCESSED", "outcome": outcome,
            "tenant_id": str(tenant_id), "origin": "SYSTEM", "details": {"throttle_seconds": int(self._INTERVAL)},
        })

    def resolve(self, reference: str, *, tenant_id: uuid.UUID) -> SecretHandle:
        try:
            handle = self._inner.resolve(reference, tenant_id=tenant_id)
        except SecretResolutionError:
            self._note(tenant_id, "failure")
            raise
        self._note(tenant_id, "success")
        return handle

    def exists(self, reference: str, *, tenant_id: uuid.UUID) -> bool:
        return self._inner.exists(reference, tenant_id=tenant_id)


_audited: dict = {"inner": None, "wrapper": None}


def get_secret_resolver() -> SecretResolver:
    """Resolver s evidencí přístupu (viz `_AuditedResolver`). `raw_secret_resolver()` vrací vnitřní resolver."""
    if _audited["inner"] is not _resolver:
        _audited["inner"], _audited["wrapper"] = _resolver, _AuditedResolver(_resolver)
    return _audited["wrapper"]


def raw_secret_resolver() -> SecretResolver:
    return _resolver


def set_secret_resolver(resolver: SecretResolver) -> SecretResolver:
    """Dosadí resolver (start aplikace / testy); vrací předchozí. Drží se jen RESOLVER, nikdy hodnoty."""
    global _resolver
    previous, _resolver = _resolver, resolver
    return previous
