"""
SEC-PROD-4: šifrování integration secrets at rest (application-level authenticated encryption).

- Algoritmus: AES-256-GCM (knihovna `cryptography`, výslovná závislost v requirements.txt).
- Formát (verzovaný, kvůli rotaci klíčů):  enc:v1:<key_id>:<base64url(nonce12 || ciphertext+tag)>
- AAD = "esl-integration-secret:v1:<context>", kde context = "<integration_id>:<config key>" —
  ciphertext nejde přenést do jiné integrace/pole (výměna hodnot mezi řádky = chyba ověření).
- Klíče jen z prostředí: INTEGRATION_ENCRYPTION_KEY (aktivní, id INTEGRATION_ENCRYPTION_KEY_ID)
  + INTEGRATION_ENCRYPTION_OLD_KEYS ("kid:base64,...") pro dešifrování po rotaci. Nikdy v DB.
- Chybové zprávy nikdy neobsahují klíč ani plaintext.
"""
from __future__ import annotations

import base64
import binascii
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.core.config import Settings, settings as default_settings

PREFIX = "enc:"
VERSION = "v1"
_AAD_PREFIX = "esl-integration-secret:v1:"


class SecretBoxError(Exception):
    """`code`: not_configured | bad_key | unknown_key | malformed | decrypt_failed."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _decode_key(raw: str) -> bytes:
    try:
        key = base64.urlsafe_b64decode(raw.strip() + "=" * (-len(raw.strip()) % 4))
    except (binascii.Error, ValueError):
        try:
            key = base64.b64decode(raw.strip(), validate=True)
        except (binascii.Error, ValueError):
            raise SecretBoxError("bad_key")
    if len(key) != 32 or len(set(key)) < 8:
        raise SecretBoxError("bad_key")
    return key


def key_problems(s: Settings) -> list[str]:
    """Pro production guard: problémy s konfigurací klíčů (bez hodnot klíčů)."""
    problems = []
    if not s.INTEGRATION_ENCRYPTION_KEY.strip():
        problems.append("INTEGRATION_ENCRYPTION_KEY není nastaven (šifrování integration secrets je v production povinné)")
    else:
        try:
            _decode_key(s.INTEGRATION_ENCRYPTION_KEY)
        except SecretBoxError:
            problems.append("INTEGRATION_ENCRYPTION_KEY není platný 32bajtový klíč (base64) nebo je slabý")
        if not s.INTEGRATION_ENCRYPTION_KEY_ID.strip() or ":" in s.INTEGRATION_ENCRYPTION_KEY_ID:
            problems.append("INTEGRATION_ENCRYPTION_KEY_ID je prázdné nebo obsahuje ':'")
    try:
        _old_keys(s)
    except SecretBoxError:
        problems.append("INTEGRATION_ENCRYPTION_OLD_KEYS má neplatný formát (kid:base64,...)")
    return problems


def _old_keys(s: Settings) -> dict[str, bytes]:
    keys: dict[str, bytes] = {}
    for item in filter(None, (p.strip() for p in s.INTEGRATION_ENCRYPTION_OLD_KEYS.split(","))):
        kid, sep, raw = item.partition(":")
        if not sep or not kid:
            raise SecretBoxError("bad_key")
        keys[kid] = _decode_key(raw)
    return keys


def is_configured(s: Settings | None = None) -> bool:
    s = s or default_settings
    return bool(s.INTEGRATION_ENCRYPTION_KEY.strip())


def is_encrypted(value) -> bool:
    return isinstance(value, str) and value.startswith(f"{PREFIX}{VERSION}:")


def _aad(context: str) -> bytes:
    return (_AAD_PREFIX + context).encode("utf-8")


def encrypt(plaintext: str, context: str, s: Settings | None = None) -> str:
    s = s or default_settings
    if not is_configured(s):
        raise SecretBoxError("not_configured")
    key = _decode_key(s.INTEGRATION_ENCRYPTION_KEY)
    nonce = os.urandom(12)
    sealed = AESGCM(key).encrypt(nonce, plaintext.encode("utf-8"), _aad(context))
    blob = base64.urlsafe_b64encode(nonce + sealed).decode("ascii").rstrip("=")
    return f"{PREFIX}{VERSION}:{s.INTEGRATION_ENCRYPTION_KEY_ID}:{blob}"


def decrypt(value: str, context: str, s: Settings | None = None) -> str:
    s = s or default_settings
    try:
        _prefix, version, kid, blob = value.split(":", 3)
    except ValueError:
        raise SecretBoxError("malformed")
    if f"{_prefix}:" != PREFIX or version != VERSION:
        raise SecretBoxError("malformed")
    keys = _old_keys(s)
    if is_configured(s):
        keys[s.INTEGRATION_ENCRYPTION_KEY_ID] = _decode_key(s.INTEGRATION_ENCRYPTION_KEY)
    if not keys:
        raise SecretBoxError("not_configured")
    if kid not in keys:
        raise SecretBoxError("unknown_key")
    try:
        raw = base64.urlsafe_b64decode(blob + "=" * (-len(blob) % 4))
        nonce, sealed = raw[:12], raw[12:]
        return AESGCM(keys[kid]).decrypt(nonce, sealed, _aad(context)).decode("utf-8")
    except (InvalidTag, ValueError, binascii.Error, UnicodeDecodeError):
        raise SecretBoxError("decrypt_failed")


def reveal(value, context: str, s: Settings | None = None):
    """Hodnota pro použití providerem: šifrovaná -> dešifrovat, legacy plaintext -> beze změny."""
    return decrypt(value, context, s) if is_encrypted(value) else value


def needs_reencryption(value: str, s: Settings | None = None) -> bool:
    """Šifrováno jiným (starým) klíčem než aktivním -> kandidát na re-encrypt po rotaci."""
    s = s or default_settings
    if not is_encrypted(value):
        return False
    return value.split(":", 3)[2] != s.INTEGRATION_ENCRYPTION_KEY_ID
