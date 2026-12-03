"""
SEC-PROD-2: bezpečnostní hranice integrací (ERP providery).

1) Stabilní chybové kódy (`IntegrationError`) — klient/SystemEvent/IntegrationSync dostane jen
   kód + obecnou zprávu; interní detail (cesty, hostname, IP, socket chyby) jen do logu.
2) REST SSRF ochrana (`validate_rest_url`, `safe_get_json`):
   - jen https://, žádné credentials v URL,
   - hostname se RESOLVUJE (IPv4 i IPv6) a VŠECHNY adresy musí být veřejné (ne loopback,
     private/RFC1918, link-local vč. 169.254.169.254, CGNAT, unspecified, multicast, reserved,
     IPv4-mapped/6to4/Teredo zabalené privátní adresy); odmítnuty i single-label a
     .local/.internal/.localhost názvy (Docker service names jako `db`, `redis`),
   - DNS rebinding / TOCTOU: request jde na PŘEDEM OVĚŘENOU IP (URL přepsána na IP),
     `Host` hlavička a TLS SNI = původní hostname a certifikát se ověřuje proti hostname
     (httpcore `sni_hostname` extension) — druhý DNS dotaz s jinou odpovědí se nepoužije,
   - redirecty zakázané (3xx = chyba), `trust_env=False` (žádný proxy z prostředí),
     timeouty, limit velikosti odpovědi (streamované čtení), jen JSON content.
   INTEGRATION_ALLOW_PRIVATE_NETWORK=true (jen dev, production guard odmítne) povolí
   privátní adresy pro lokální ERP mock; https a ostatní pravidla platí vždy.
3) CSV sandbox (`resolve_csv_path`): jen soubor uvnitř <INTEGRATION_CSV_BASE_DIR>/<tenant_id>/
   po resolve() (symlinky rozbalené), žádné absolutní cesty ani `..`; bez base dir fail closed.
4) Maskování secrets v konfiguraci (`mask_config`, `merge_config_secrets`).
"""
from __future__ import annotations

import ipaddress
import json
import logging
import socket
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Callable
from urllib.parse import quote, urlsplit

import httpx

from app.core.config import settings
from app.core.logging_config import is_sensitive_key, redact

logger = logging.getLogger("app.integrations")

SECRET_MASK = "********"

# kód -> veřejná (klientovi bezpečná) zpráva
ERROR_MESSAGES: dict[str, str] = {
    "INTEGRATION_URL_REJECTED": "Adresa integrace není povolená (vyžadováno https:// na veřejnou adresu).",
    "INTEGRATION_CONNECTION_FAILED": "Nepodařilo se spojit se systémem integrace.",
    "INTEGRATION_TIMEOUT": "Systém integrace neodpověděl včas.",
    "INTEGRATION_REDIRECT_REJECTED": "Systém integrace vrátil přesměrování, které není povoleno.",
    "INTEGRATION_HTTP_ERROR": "Systém integrace vrátil chybovou odpověď.",
    "INTEGRATION_RESPONSE_TOO_LARGE": "Odpověď systému integrace je příliš velká.",
    "INTEGRATION_INVALID_RESPONSE": "Odpověď systému integrace nemá očekávaný formát.",
    "CSV_IMPORT_DIR_NOT_CONFIGURED": "Import CSV není na serveru nakonfigurován.",
    "CSV_PATH_REJECTED": "Cesta k CSV souboru není povolená (jen název souboru v importním adresáři).",
    "CSV_FILE_NOT_FOUND": "CSV soubor v importním adresáři neexistuje.",
    "CSV_FILE_TOO_LARGE": "CSV soubor je příliš velký.",
    "CSV_INVALID_CONTENT": "CSV soubor nemá očekávaný formát.",
    "INTEGRATION_CONFIG_INVALID": "Konfigurace integrace je neplatná.",
    "INTEGRATION_ENCRYPTION_NOT_CONFIGURED": "Šifrování tajných údajů integrací není na serveru nakonfigurováno.",
    "INTEGRATION_SECRET_UNREADABLE": "Tajný údaj integrace nelze dešifrovat (chybí nebo nesouhlasí šifrovací klíč).",
    "INTEGRATION_SYNC_FAILED": "Synchronizace integrace selhala.",
    "PROMOTIONS_FEED_FAILED": "Načtení promocí ze systému integrace selhalo.",
    "PROMOTIONS_PERSIST_FAILED": "Uložení promocí selhalo.",
}


class IntegrationError(Exception):
    """Chyba integrace se stabilním kódem. `str()` vrací jen kód (nikdy interní detail)."""

    def __init__(self, code: str, *, http_status: int | None = None):
        if code not in ERROR_MESSAGES:
            code = "INTEGRATION_SYNC_FAILED"
        self.code = code
        self.http_status = http_status
        super().__init__(code)

    @property
    def public_message(self) -> str:
        msg = ERROR_MESSAGES[self.code]
        if self.code == "INTEGRATION_HTTP_ERROR" and self.http_status:
            msg = f"{msg} (HTTP {self.http_status})"
        return msg


def public_error(exc: BaseException) -> dict:
    """Bezpečná reprezentace chyby pro API/IntegrationSync/audit: {code, error}."""
    err = exc if isinstance(exc, IntegrationError) else IntegrationError("INTEGRATION_SYNC_FAILED")
    return {"code": err.code, "error": err.public_message}


def log_integration_exception(event: str, exc: BaseException, **context) -> None:
    """Interní detail jen do logu (logging filtr navíc redaguje secrets/credentials v textu)."""
    cause = exc.__cause__ or exc.__context__  # původní socket/httpx/OS chyba za IntegrationError
    logger.error(event, extra={
        **context, "error_type": type(exc).__name__, "error_detail": redact(str(exc))[:500],
        "cause_type": type(cause).__name__ if cause else None,
        "cause_detail": redact(str(cause))[:500] if cause else None,
    })


# ---------------------------------------------------------------------------------------- IP policy
_BLOCKED_HOST_SUFFIXES = (".localhost", ".local", ".internal", ".lan", ".home", ".corp", ".intranet")


def _ip_is_public(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv6Address):
        for embedded in (ip.ipv4_mapped, ip.sixtofour, ip.teredo[1] if ip.teredo else None):
            if embedded is not None and not _ip_is_public(embedded):
                return False
    return not (
        ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved
        or ip.is_unspecified or not ip.is_global
    )


def _allow_private() -> bool:
    return settings.INTEGRATION_ALLOW_PRIVATE_NETWORK and not settings.is_production


Resolver = Callable[[str, int], list[str]]


def default_resolver(host: str, port: int) -> list[str]:
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return sorted({info[4][0] for info in infos})


@dataclass(frozen=True)
class RestTarget:
    host: str           # původní hostname (Host hlavička, SNI, ověření certifikátu)
    port: int
    base_path: str
    pinned_ip: str      # ověřená adresa, na kterou se skutečně připojuje


def validate_rest_url(url: str) -> tuple[str, int, str]:
    """Syntaktická kontrola (bez DNS) — používá se i při uložení konfigurace."""
    if not isinstance(url, str) or not url.strip():
        raise IntegrationError("INTEGRATION_URL_REJECTED")
    parts = urlsplit(url.strip())
    if parts.scheme.lower() != "https" or not parts.hostname:
        raise IntegrationError("INTEGRATION_URL_REJECTED")
    if parts.username or parts.password or "@" in parts.netloc:
        raise IntegrationError("INTEGRATION_URL_REJECTED")
    host = parts.hostname.rstrip(".").lower()
    try:
        port = parts.port or 443
    except ValueError:
        raise IntegrationError("INTEGRATION_URL_REJECTED")
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        if not _allow_private() and not _ip_is_public(literal):
            raise IntegrationError("INTEGRATION_URL_REJECTED")
    elif not _allow_private():
        if host == "localhost" or host.endswith(_BLOCKED_HOST_SUFFIXES) or "." not in host:
            raise IntegrationError("INTEGRATION_URL_REJECTED")
    return host, port, parts.path.rstrip("/")


def resolve_rest_target(url: str, resolver: Resolver | None = None) -> RestTarget:
    host, port, base_path = validate_rest_url(url)
    try:
        literal = ipaddress.ip_address(host)
        addresses = [str(literal)]
    except ValueError:
        try:
            addresses = (resolver or default_resolver)(host, port)
        except (OSError, UnicodeError):
            raise IntegrationError("INTEGRATION_CONNECTION_FAILED")
    if not addresses:
        raise IntegrationError("INTEGRATION_CONNECTION_FAILED")
    parsed = [ipaddress.ip_address(a.split("%")[0]) for a in addresses]
    # Fail closed: pokud JAKÁKOLI adresa není veřejná, celé jméno se odmítne (DNS s mixem odpovědí).
    if not _allow_private() and not all(_ip_is_public(ip) for ip in parsed):
        raise IntegrationError("INTEGRATION_URL_REJECTED")
    return RestTarget(host=host, port=port, base_path=base_path, pinned_ip=str(parsed[0]))


def safe_get_json(
    base_url: str, path: str, *, headers: dict[str, str] | None = None,
    resolver: Resolver | None = None, transport: httpx.BaseTransport | None = None,
):
    """GET na ověřenou (pinned) IP, bez redirectů, s limitem velikosti; vrací JSON."""
    target = resolve_rest_target(base_url, resolver)
    ip_literal = f"[{target.pinned_ip}]" if ":" in target.pinned_ip else target.pinned_ip
    url = f"https://{ip_literal}:{target.port}{target.base_path}{path}"
    host_header = target.host if target.port == 443 else f"{target.host}:{target.port}"
    request_headers = {**(headers or {}), "Host": host_header, "Accept": "application/json"}
    max_bytes = settings.INTEGRATION_MAX_RESPONSE_BYTES
    timeout = httpx.Timeout(settings.INTEGRATION_HTTP_TIMEOUT_SECONDS, connect=min(5.0, settings.INTEGRATION_HTTP_TIMEOUT_SECONDS))
    try:
        with httpx.Client(timeout=timeout, follow_redirects=False, trust_env=False, transport=transport) as client:
            request = client.build_request(
                "GET", url, headers=request_headers, extensions={"sni_hostname": target.host},
            )
            response = client.send(request, stream=True)
            try:
                if response.is_redirect or 300 <= response.status_code < 400:
                    raise IntegrationError("INTEGRATION_REDIRECT_REJECTED")
                if response.status_code >= 400:
                    raise IntegrationError("INTEGRATION_HTTP_ERROR", http_status=response.status_code)
                declared = response.headers.get("content-length")
                if declared and declared.isdigit() and int(declared) > max_bytes:
                    raise IntegrationError("INTEGRATION_RESPONSE_TOO_LARGE")
                content_type = response.headers.get("content-type", "").lower()
                if "json" not in content_type:
                    raise IntegrationError("INTEGRATION_INVALID_RESPONSE")
                body = bytearray()
                for chunk in response.iter_bytes():
                    body.extend(chunk)
                    if len(body) > max_bytes:
                        raise IntegrationError("INTEGRATION_RESPONSE_TOO_LARGE")
            finally:
                response.close()
    except IntegrationError:
        raise
    except httpx.TimeoutException:
        raise IntegrationError("INTEGRATION_TIMEOUT")
    except httpx.HTTPError:
        raise IntegrationError("INTEGRATION_CONNECTION_FAILED")
    try:
        return json.loads(bytes(body))
    except (ValueError, UnicodeDecodeError):
        raise IntegrationError("INTEGRATION_INVALID_RESPONSE")


def quote_path_segment(value: str) -> str:
    """Hodnota z ERP (např. external_id) jako JEDEN path segment — žádné `../` ani `?`."""
    return quote(str(value), safe="")


# ---------------------------------------------------------------------------------------- CSV sandbox
def validate_csv_filename(filename) -> str:
    """Jen relativní název souboru (případně podadresář) bez `..`, absolutní cesty či disku."""
    if not isinstance(filename, str) or not filename.strip() or "\x00" in filename:
        raise IntegrationError("CSV_PATH_REJECTED")
    name = filename.strip()
    for pure in (PurePosixPath(name), PureWindowsPath(name)):
        if pure.is_absolute() or pure.drive or pure.root or ".." in pure.parts:
            raise IntegrationError("CSV_PATH_REJECTED")
    if name.startswith(("~", "/", "\\")):
        raise IntegrationError("CSV_PATH_REJECTED")
    return name


def resolve_csv_path(tenant_id, filename) -> Path:
    """Soubor uvnitř <base>/<tenant_id>/ po rozbalení symlinků; jinak IntegrationError."""
    name = validate_csv_filename(filename)
    base = settings.INTEGRATION_CSV_BASE_DIR.strip()
    if not base:
        raise IntegrationError("CSV_IMPORT_DIR_NOT_CONFIGURED")
    tenant_dir = (Path(base) / str(tenant_id)).resolve()
    candidate = (tenant_dir / name).resolve()
    if not candidate.is_relative_to(tenant_dir) or candidate == tenant_dir:
        raise IntegrationError("CSV_PATH_REJECTED")
    if not candidate.is_file():
        raise IntegrationError("CSV_FILE_NOT_FOUND")
    if candidate.stat().st_size > settings.INTEGRATION_MAX_CSV_BYTES:
        raise IntegrationError("CSV_FILE_TOO_LARGE")
    return candidate


# ---------------------------------------------------------------------------------------- secrets
def mask_config(config: dict | None) -> dict:
    """Konfigurace pro API odpověď: hodnoty citlivých klíčů nahrazeny maskou (nebo None, pokud nejsou)."""
    out = {}
    for key, value in (config or {}).items():
        if isinstance(key, str) and is_sensitive_key(key):
            out[key] = SECRET_MASK if value not in (None, "") else None
        else:
            out[key] = value
    return out


def audit_config(config: dict | None) -> dict:
    """Konfigurace pro AuditLog: citlivé klíče i credentials v URL redigované."""
    return redact(dict(config or {}))


def merge_config_secrets(new_config: dict, old_config: dict | None) -> dict:
    """
    Update semantika citlivých klíčů:
      - klíč chybí nebo má hodnotu SECRET_MASK -> ponechá se stávající secret,
      - hodnota None -> secret se odstraní,
      - jiná hodnota -> nový secret.
    Maska se tak nikdy neuloží jako skutečný secret. Necitlivé klíče = hodnoty z nového configu.
    """
    old = dict(old_config or {})
    merged: dict = {}
    for key, value in new_config.items():
        if isinstance(key, str) and is_sensitive_key(key):
            if value == SECRET_MASK:
                if key in old:
                    merged[key] = old[key]
            elif value is not None:
                merged[key] = value
        else:
            merged[key] = value
    for key, value in old.items():
        if isinstance(key, str) and is_sensitive_key(key) and key not in new_config:
            merged[key] = value
    return merged


def reject_mask_as_secret(config: dict) -> None:
    """Při vytvoření integrace nesmí maska projít jako skutečná hodnota secretu."""
    for key, value in config.items():
        if isinstance(key, str) and is_sensitive_key(key) and value == SECRET_MASK:
            raise IntegrationError("INTEGRATION_CONFIG_INVALID")
