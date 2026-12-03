"""
OPS-2: centralizované strukturované (JSON) logování — čistě Python stdlib.

Jediné místo, které konfiguruje root logger pro VŠECHNY procesy aplikace
(uvicorn/FastAPI, Celery worker, Celery beat). Každý záznam je jeden JSON
řádek na stdout s poli:

  timestamp, level, logger, message
  + kontext (pokud je v danou chvíli znám): request_id, tenant_id, user_id,
    task_id, task_name
  + libovolná `extra={...}` pole volajícího (device_id, job_id, job_item_id,
    campaign_id, product_id, stage, ...)
  + `exc_info` s plným tracebackem u `logger.exception(...)`.

Kontext se nese přes `contextvars` — HTTP middleware (app/main.py) ho nastaví
pro celý request, Celery signály (app/core/celery_observability.py) pro celé
vykonání tasku. Volající kód tedy request_id/task_id nikdy nepředává ručně.

REDAKCE (bod 2 zadání): `redact()` se aplikuje na zprávu, na všechna extra pole
(rekurzivně, podle jména klíče i podle obsahu hodnoty) i na text tracebacku —
Authorization/Bearer tokeny, JWT, password/secret/token/api_key hodnoty a
credentials v URL userinfo (`redis://user:pass@host`) se nikdy nevypíší.
"""
from __future__ import annotations

import contextvars
import json
import logging
import re
import sys
from datetime import datetime, timezone
from typing import Any

# --------------------------------------------------------------------------------------
# Kontext
# --------------------------------------------------------------------------------------

CONTEXT_FIELDS = ("request_id", "tenant_id", "user_id", "task_id", "task_name")

_context: dict[str, contextvars.ContextVar[str | None]] = {
    name: contextvars.ContextVar(f"esl_log_{name}", default=None) for name in CONTEXT_FIELDS
}


def bind_context(**values: Any) -> dict[str, contextvars.Token]:
    """Nastaví kontextová pole (None hodnoty se ignorují). Vrací tokeny pro `reset_context`."""
    tokens: dict[str, contextvars.Token] = {}
    for name, value in values.items():
        if name not in _context or value is None:
            continue
        tokens[name] = _context[name].set(str(value))
    return tokens


def reset_context(tokens: dict[str, contextvars.Token]) -> None:
    for name, token in tokens.items():
        try:
            _context[name].reset(token)
        except ValueError:
            # Token z jiného contextu (např. Celery signál v jiném vlákně) — prostě vyčistit.
            _context[name].set(None)


def get_context() -> dict[str, str]:
    return {name: var.get() for name, var in _context.items() if var.get() is not None}


def get_request_id() -> str | None:
    return _context["request_id"].get()


# --------------------------------------------------------------------------------------
# Redakce
# --------------------------------------------------------------------------------------

REDACTED = "[REDACTED]"

# Citlivé je jméno klíče, které citlivým slovem KONČÍ (volitelně s prefixem
# oddělovaným _ / -): password, db_password, refresh_token, X-Api-Key,
# JWT_SECRET_KEY, Set-Cookie. NE pouhý substring — token_count, tokens_used,
# password_changed, secretary, api_key_rotation_days zůstávají čitelné.
_SENSITIVE_WORDS = (
    r"authorization|password|passwd|pwd|secret|secret[_-]?key|token|api[_-]?key|apikey"
    r"|credentials?|cookie|private[_-]?key"
)
_SENSITIVE_KEY_RE = re.compile(rf"^(?:.*[_\-])?(?:{_SENSITIVE_WORDS})$", re.IGNORECASE)


def is_sensitive_key(key: str) -> bool:
    return bool(_SENSITIVE_KEY_RE.match(key))


_VALUE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    # scheme://user:pass@host -> scheme://[REDACTED]@host
    (re.compile(r"(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*://)[^/\s@]+@"), r"\g<scheme>" + REDACTED + "@"),
    # Bearer <token> (token >= 8 znaků — "Bearer token missing" apod. zůstane čitelné)
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=\-]{8,}"), "Bearer " + REDACTED),
    # Basic jen v kontextu Authorization hlavičky ("BASIC template" není secret)
    (re.compile(r"(?i)(authorization[\"']?\s*[:=]\s*[\"']?)basic\s+[A-Za-z0-9+/=]+"), r"\1Basic " + REDACTED),
    # holý JWT (header.payload.signature, header vždy začíná "eyJ")
    (re.compile(r"\beyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]*"), REDACTED),
    # key=value / key: value / "key": "value" — klíč musí citlivým slovem KONČIT
    (
        re.compile(
            rf"(?i)(?P<key>[\"']?\b(?:[\w]*[_\-])?(?:{_SENSITIVE_WORDS})(?![\w\-])[\"']?)"
            r"(?P<sep>\s*[=:]\s*)(?P<quote>[\"']?)(?!\[REDACTED\]|Bearer \[REDACTED\]|Basic \[REDACTED\])[^\s&,;\"'}]+"
        ),
        r"\g<key>\g<sep>\g<quote>" + REDACTED,
    ),
]


def redact_text(text: str) -> str:
    for pattern, replacement in _VALUE_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def redact(value: Any, *, _depth: int = 0) -> Any:
    """Rekurzivně redaguje hodnotu pro log (dict podle jména klíče, stringy podle obsahu)."""
    if _depth > 6:
        return "[TRUNCATED]"
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        out = {}
        for key, val in value.items():
            if isinstance(key, str) and is_sensitive_key(key):
                out[key] = REDACTED
            else:
                out[key] = redact(val, _depth=_depth + 1)
        return out
    if isinstance(value, (list, tuple, set)):
        return [redact(v, _depth=_depth + 1) for v in value]
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return redact_text(str(value))


# --------------------------------------------------------------------------------------
# Formatter / filter
# --------------------------------------------------------------------------------------

# Atributy, které má každý LogRecord — vše ostatní v `record.__dict__` je `extra=`.
_STANDARD_RECORD_ATTRS = frozenset(
    vars(logging.LogRecord("x", logging.INFO, "x", 0, "x", None, None)).keys()
) | {"message", "asctime", "taskName"}


class ContextFilter(logging.Filter):
    """Doplní do záznamu aktuální request/task kontext (explicitní `extra` má přednost)."""

    def filter(self, record: logging.LogRecord) -> bool:
        for name, value in get_context().items():
            if getattr(record, name, None) is None:
                setattr(record, name, value)
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": redact_text(record.getMessage()),
        }
        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_ATTRS or key.startswith("_"):
                continue
            if key not in CONTEXT_FIELDS and is_sensitive_key(key):
                payload[key] = REDACTED
            else:
                payload[key] = redact(value)
        # Kontext i bez ContextFilter na handleru (explicitní extra má přednost).
        for name, value in get_context().items():
            payload.setdefault(name, value)
        if record.exc_info:
            payload["exc_type"] = record.exc_info[0].__name__ if record.exc_info[0] else None
            payload["exc_info"] = redact_text(self.formatException(record.exc_info))
        elif record.exc_text:
            payload["exc_info"] = redact_text(record.exc_text)
        if record.stack_info:
            payload["stack_info"] = redact_text(self.formatStack(record.stack_info))
        return json.dumps(payload, ensure_ascii=False, default=str)


_HANDLER_MARKER = "_esl_json_handler"


def build_handler(stream=None) -> logging.Handler:
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(JsonFormatter())
    handler.addFilter(ContextFilter())
    setattr(handler, _HANDLER_MARKER, True)
    return handler


def configure_logging(level: str | int | None = None, **_celery_signal_kwargs: Any) -> None:
    """
    Idempotentní — opakované volání (uvicorn --reload, Celery `setup_logging`
    signál, testy) nepřidá druhý handler. Signatura snese i kwargs Celery
    `setup_logging` signálu (loglevel, logfile, format, colorize); Celery
    `loglevel` se záměrně ignoruje ve prospěch `settings.LOG_LEVEL`.
    """
    if level is None:
        from app.core.config import settings
        level = settings.LOG_LEVEL
    if isinstance(level, str):
        level = logging.getLevelName(level.upper())
        if not isinstance(level, int):
            level = logging.INFO

    root = logging.getLogger()
    if not any(getattr(h, _HANDLER_MARKER, False) for h in root.handlers):
        # Odstranit jen plain StreamHandlery (basicConfig/uvicorn default) — ne
        # handlery třetích stran (pytest caplog apod.).
        for h in list(root.handlers):
            if type(h) is logging.StreamHandler:
                root.removeHandler(h)
        root.addHandler(build_handler())
    root.setLevel(level)

    # uvicorn si konfiguruje vlastní loggery dřív, než importuje app — přesměrovat
    # je na JSON root handler. `uvicorn.access` vypnut: request log (method, path
    # BEZ query, status, duration, request_id) zapisuje HTTP middleware (access
    # log uvicornu by vypisoval i query string).
    for name in ("uvicorn", "uvicorn.error"):
        lg = logging.getLogger(name)
        lg.handlers = []
        lg.propagate = True
    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False
    access.disabled = True
    # SQL echo nikdy (parametry mohou obsahovat citlivá data).
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
