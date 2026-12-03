"""
SEC-PROD-4: operátorské bezpečnostní nástroje (spouští `python -m app.ops_cli ...`). Všechny jsou
DEFAULTNĚ DRY-RUN, idempotentní a nikdy nevypisují hodnotu secretu — jen počty, id řádků a jména klíčů.

1) encrypt_integration_secrets — migrace legacy plaintext integration secrets na šifrovaný formát
   (a re-encrypt hodnot starším klíčem po rotaci). Pro každou hodnotu: encrypt -> decrypt ověření
   == původní plaintext -> teprve pak zápis; každá integrace ve vlastní transakci (chyba jedné
   neovlivní ostatní ani nic nesmaže).
2) scan_audit_secrets — historické AuditLog řádky s plaintext hodnotou u známých citlivých klíčů
   (old_value/new_value/details). --apply nahradí POUZE tyto hodnoty "[REDACTED]", zbytek řádku
   (akce, čas, aktér, ostatní pole) zůstává. Vyžaduje DB účet s UPDATE na audit_logs (owner/migrační
   role) — aplikační role má audit_logs append-only.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.core import secret_box
from app.core.logging_config import REDACTED, is_sensitive_key


# ---------------------------------------------------------------------------------------- integrations
@dataclass
class EncryptReport:
    integrations_scanned: int = 0
    plaintext_values: int = 0
    reencrypt_values: int = 0
    encrypted: int = 0
    failed_integrations: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def encrypt_integration_secrets(db: Session, *, apply: bool = False) -> EncryptReport:
    from app.models.integration import Integration

    if apply and not secret_box.is_configured():
        raise secret_box.SecretBoxError("not_configured")
    report = EncryptReport()
    for integration in db.query(Integration).order_by(Integration.id).all():
        report.integrations_scanned += 1
        config = dict(integration.config or {})
        changed = False
        try:
            for key, value in list(config.items()):
                if not (isinstance(key, str) and is_sensitive_key(key) and isinstance(value, str) and value):
                    continue
                context = f"{integration.id}:{key}"
                if secret_box.is_encrypted(value):
                    if not secret_box.needs_reencryption(value):
                        continue
                    report.reencrypt_values += 1
                    plaintext = secret_box.decrypt(value, context)
                else:
                    report.plaintext_values += 1
                    plaintext = value
                if not apply:
                    continue
                sealed = secret_box.encrypt(plaintext, context)
                if secret_box.decrypt(sealed, context) != plaintext:  # ověření před zápisem
                    raise secret_box.SecretBoxError("decrypt_failed")
                config[key] = sealed
                changed = True
            if apply and changed:
                integration.config = config
                flag_modified(integration, "config")
                db.commit()
                report.encrypted += 1
        except secret_box.SecretBoxError:
            db.rollback()
            report.failed_integrations.append(str(integration.id))
    return report


# ---------------------------------------------------------------------------------------- audit history
def _find_secrets(value, path: str = "") -> list[str]:
    """Cesty k citlivým klíčům s plaintext hodnotou (bez hodnot)."""
    hits: list[str] = []
    if isinstance(value, dict):
        for key, val in value.items():
            here = f"{path}.{key}" if path else str(key)
            if isinstance(key, str) and is_sensitive_key(key) and val not in (None, "", REDACTED) \
                    and not secret_box.is_encrypted(val):
                hits.append(here)
            else:
                hits.extend(_find_secrets(val, here))
    elif isinstance(value, list):
        for i, item in enumerate(value):
            hits.extend(_find_secrets(item, f"{path}[{i}]"))
    return hits


def _redact_known(value):
    if isinstance(value, dict):
        return {k: (REDACTED if isinstance(k, str) and is_sensitive_key(k) and v not in (None, "", REDACTED)
                    else _redact_known(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_known(v) for v in value]
    return value


@dataclass
class AuditScanReport:
    rows_scanned: int = 0
    rows_with_secrets: int = 0
    secret_values: int = 0
    by_action: dict = field(default_factory=dict)
    by_key: dict = field(default_factory=dict)
    row_ids: list[str] = field(default_factory=list)
    redacted_rows: int = 0

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def scan_audit_secrets(db: Session, *, apply: bool = False, batch_size: int = 500) -> AuditScanReport:
    from app.models.audit import AuditLog

    report = AuditScanReport()
    last_id = None
    while True:
        q = db.query(AuditLog).order_by(AuditLog.id)
        if last_id is not None:
            q = q.filter(AuditLog.id > last_id)
        rows = q.limit(batch_size).all()
        if not rows:
            break
        for row in rows:
            report.rows_scanned += 1
            found = []
            for column in ("old_value", "new_value", "details"):
                found += [f"{column}.{p}" for p in _find_secrets(getattr(row, column))]
            if not found:
                continue
            report.rows_with_secrets += 1
            report.secret_values += len(found)
            action = row.action.value if hasattr(row.action, "value") else str(row.action)
            report.by_action[action] = report.by_action.get(action, 0) + 1
            for p in found:
                leaf = p.rsplit(".", 1)[-1]
                report.by_key[leaf] = report.by_key.get(leaf, 0) + 1
            report.row_ids.append(str(row.id))
            if apply:
                for column in ("old_value", "new_value", "details"):
                    current = getattr(row, column)
                    if current is not None:
                        setattr(row, column, _redact_known(current))
                        flag_modified(row, column)
                report.redacted_rows += 1
        if apply:
            db.commit()
        last_id = rows[-1].id
    return report
