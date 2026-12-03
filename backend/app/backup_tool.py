"""
SEC-PROD-4: automatizované šifrované zálohy PostgreSQL (navazuje na deploy/scripts/backup.sh a
restore-check.sh — stejný pg_dump -Fc formát, stejný princip obnovy do NOVÉ dočasné DB).

Běží v kontejneru `backup` (backend/Dockerfile.backup: python + pg_dump + age), jen standardní
knihovna (image neobsahuje aplikaci ani její závislosti). Příkazy:
    python -m app.backup_tool backup          # pg_dump -> age šifrování -> sha256 -> off-site -> retence
    python -m app.backup_tool restore-check   # nejnovější záloha: dešifrovat -> pg_restore do temp DB -> ověřit
    python -m app.backup_tool retention       # jen retence
    python -m app.backup_tool loop            # plánovač (interval backup + interval restore-check)
    python -m app.backup_tool health          # healthcheck: poslední úspěšná záloha není starší než limit

Bezpečnost:
- Šifrování je POVINNÉ (age: X25519 + ChaCha20-Poly1305, authenticated). Na backup hostu stačí
  VEŘEJNÝ klíč příjemce (ESL_BACKUP_AGE_RECIPIENTS_FILE); privátní identita
  (ESL_BACKUP_AGE_IDENTITY_FILE) je potřeba jen pro restore-check/obnovu.
- Plaintext dump existuje jen dočasně v 0700 adresáři a maže se vždy (i při chybě).
- DB přihlašovací údaje jen z libpq prostředí (PGHOST/PGUSER/PGPASSWORD...), nikdy v argv ani logu.
- Off-site: ESL_BACKUP_OFFSITE_DIR (připojený cíl: NFS/SMB/rclone mount/host dir) a/nebo
  ESL_BACKUP_OFFSITE_COMMAND (např. "rclone copy {file} remote:esl") — bez vendor lock-inu;
  credentials off-site nástroje dodává operátor prostředím, nikdy image.
- Stav v <ESL_BACKUP_DIR>/status.json (monitoring/healthcheck); chyba = exit 1 + JSON log řádek.
"""
from __future__ import annotations

import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

ARTIFACT_PREFIX = "esl_"
ARTIFACT_SUFFIX = ".dump.age"
STATUS_FILE = "status.json"

Runner = Callable[..., subprocess.CompletedProcess]


def _default_runner(*args, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(*args, **kwargs)  # noqa: S603 — pevné argv, žádný shell


class BackupError(RuntimeError):
    def __init__(self, stage: str, message: str):
        super().__init__(f"{stage}: {message}")
        self.stage = stage


@dataclass
class Config:
    backup_dir: Path
    recipients_file: str
    identity_file: str
    retention_days: int
    keep_min: int
    interval_seconds: int
    restore_check_interval_seconds: int
    offsite_dir: str
    offsite_command: str
    max_age_seconds: int

    @classmethod
    def from_env(cls, env: dict | None = None) -> "Config":
        e = os.environ if env is None else env
        interval = int(e.get("ESL_BACKUP_INTERVAL_SECONDS", "86400"))
        return cls(
            backup_dir=Path(e.get("ESL_BACKUP_DIR", "/backups")),
            recipients_file=e.get("ESL_BACKUP_AGE_RECIPIENTS_FILE", ""),
            identity_file=e.get("ESL_BACKUP_AGE_IDENTITY_FILE", ""),
            retention_days=int(e.get("ESL_BACKUP_RETENTION_DAYS", "14")),
            keep_min=max(1, int(e.get("ESL_BACKUP_KEEP_MIN", "7"))),
            interval_seconds=interval,
            restore_check_interval_seconds=int(e.get("ESL_RESTORE_CHECK_INTERVAL_SECONDS", "604800")),
            offsite_dir=e.get("ESL_BACKUP_OFFSITE_DIR", ""),
            offsite_command=e.get("ESL_BACKUP_OFFSITE_COMMAND", ""),
            max_age_seconds=int(e.get("ESL_BACKUP_MAX_AGE_SECONDS", str(interval * 2 + 3600))),
        )


def log(event: str, **fields) -> None:
    print(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "event": event, **fields}), flush=True)


def _run(runner: Runner | None, args: list[str], stage: str) -> subprocess.CompletedProcess:
    result = (runner or _default_runner)(args, capture_output=True, text=True)
    if result.returncode != 0:
        # stderr pg_dump/age neobsahuje heslo (libpq ho bere z prostředí); zkráceno.
        raise BackupError(stage, (result.stderr or "").strip()[-300:] or f"exit {result.returncode}")
    return result


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _private_workdir(cfg: Config, prefix: str) -> Path:
    workdir = Path(tempfile.mkdtemp(prefix=prefix, dir=cfg.backup_dir))
    os.chmod(workdir, 0o700)
    return workdir


# ------------------------------------------------------------------------------------------ status
def read_status(cfg: Config) -> dict:
    try:
        return json.loads((cfg.backup_dir / STATUS_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def write_status(cfg: Config, **updates) -> dict:
    status = read_status(cfg)
    status.update(updates)
    tmp = cfg.backup_dir / f".{STATUS_FILE}.tmp"
    tmp.write_text(json.dumps(status, indent=2), encoding="utf-8")
    tmp.replace(cfg.backup_dir / STATUS_FILE)
    return status


# ------------------------------------------------------------------------------------------ backup
def artifacts(cfg: Config) -> list[Path]:
    """Jen soubory tohoto nástroje (esl_*.dump.age), nejnovější první."""
    files = [p for p in cfg.backup_dir.glob(f"{ARTIFACT_PREFIX}*{ARTIFACT_SUFFIX}") if p.is_file()]
    return sorted(files, key=lambda p: p.stat().st_mtime, reverse=True)


def apply_retention(cfg: Config, *, now: float | None = None) -> list[str]:
    """Smaže zálohy starší než retention_days; vždy ponechá keep_min nejnovějších. Jiné soubory nikdy."""
    cutoff = (now or time.time()) - cfg.retention_days * 86400
    removed = []
    for path in artifacts(cfg)[cfg.keep_min:]:
        if path.stat().st_mtime < cutoff:
            for victim in (path, path.with_name(path.name + ".sha256")):
                if victim.exists():
                    victim.unlink()
            removed.append(path.name)
    return removed


def _offsite(cfg: Config, files: list[Path], runner: Runner) -> list[str]:
    done = []
    if cfg.offsite_dir:
        target = Path(cfg.offsite_dir)
        if not target.is_dir():
            raise BackupError("offsite", "ESL_BACKUP_OFFSITE_DIR neexistuje nebo není adresář")
        for f in files:
            shutil.copy2(f, target / f.name)
        done.append("dir")
    if cfg.offsite_command:
        for f in files:
            _run(runner, [a.replace("{file}", str(f)) for a in shlex.split(cfg.offsite_command)], "offsite")
        done.append("command")
    return done


def run_backup(cfg: Config, *, runner: Runner | None = None, now: datetime | None = None) -> dict:
    if not cfg.recipients_file or not Path(cfg.recipients_file).is_file():
        raise BackupError("config", "ESL_BACKUP_AGE_RECIPIENTS_FILE chybí — nešifrovanou zálohu nevytvořím")
    cfg.backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    final = cfg.backup_dir / f"{ARTIFACT_PREFIX}{stamp}{ARTIFACT_SUFFIX}"
    partial = final.with_name(final.name + ".partial")
    workdir = _private_workdir(cfg, ".work-")
    try:
        plain = workdir / "db.dump"
        _run(runner, ["pg_dump", "-Fc", "--no-password", "-f", str(plain)], "pg_dump")
        _run(runner, ["age", "-R", cfg.recipients_file, "-o", str(partial), str(plain)], "encrypt")
        if not partial.exists() or partial.stat().st_size == 0:
            raise BackupError("encrypt", "šifrovaný soubor nevznikl")
        partial.replace(final)
        checksum = final.with_name(final.name + ".sha256")
        checksum.write_text(f"{_sha256(final)}  {final.name}\n", encoding="utf-8")
        offsite = _offsite(cfg, [final, checksum], runner)
        removed = apply_retention(cfg)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)  # plaintext dump nikdy nezůstane
        if partial.exists():
            partial.unlink()
    result = {"artifact": final.name, "size_bytes": final.stat().st_size, "offsite": offsite,
              "retention_removed": removed}
    write_status(cfg, last_backup_success_at=datetime.now(timezone.utc).isoformat(), last_backup=result,
                 last_backup_error=None, consecutive_failures=0)
    log("backup_succeeded", **result)
    return result


# ------------------------------------------------------------------------------------------ restore-check
def run_restore_check(cfg: Config, *, runner: Runner | None = None, artifact: Path | None = None) -> dict:
    if not cfg.identity_file or not Path(cfg.identity_file).is_file():
        raise BackupError("config", "ESL_BACKUP_AGE_IDENTITY_FILE chybí — restore-check nelze provést")
    candidates = [artifact] if artifact else artifacts(cfg)
    if not candidates:
        raise BackupError("restore", "žádná záloha k ověření")
    source = candidates[0]
    checksum = source.with_name(source.name + ".sha256")
    if checksum.exists() and checksum.read_text(encoding="utf-8").split()[0] != _sha256(source):
        raise BackupError("verify", "sha256 zálohy nesouhlasí")
    live_db = os.environ.get("PGDATABASE", "")
    database = f"esl_restore_check_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
    if database == live_db:
        raise BackupError("restore", "cílová DB == živá DB")
    workdir = _private_workdir(cfg, ".restore-")
    created = False
    try:
        plain = workdir / "db.dump"
        _run(runner, ["age", "-d", "-i", cfg.identity_file, "-o", str(plain), str(source)], "decrypt")
        _run(runner, ["createdb", "--no-password", database], "createdb")
        created = True
        _run(runner, ["pg_restore", "--no-password", "--no-owner", "--no-privileges", "--exit-on-error",
                      "-d", database, str(plain)], "pg_restore")
        psql = ["psql", "--no-password", "-d", database, "-v", "ON_ERROR_STOP=1", "-At", "-c"]
        revision = _run(runner, psql + ["SELECT string_agg(version_num, ',') FROM alembic_version"],
                        "verify").stdout.strip()
        tenants = _run(runner, psql + ["SELECT count(*) FROM tenants"], "verify").stdout.strip()
        if not revision:
            raise BackupError("verify", "obnovená DB nemá alembic_version")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
        if created:
            (runner or _default_runner)(["dropdb", "--no-password", "--if-exists", database], capture_output=True, text=True)
    result = {"artifact": source.name, "alembic_revision": revision, "tenants": tenants}
    write_status(cfg, last_restore_check_at=datetime.now(timezone.utc).isoformat(), last_restore_check=result,
                 last_restore_check_error=None)
    log("restore_check_succeeded", **result)
    return result


# ------------------------------------------------------------------------------------------ health / loop
def health(cfg: Config, *, now: datetime | None = None) -> tuple[bool, str]:
    status = read_status(cfg)
    if status.get("last_backup_error"):
        return False, "last backup attempt failed"
    if status.get("last_restore_check_error"):
        return False, "last restore-check failed"
    last = status.get("last_backup_success_at")
    if not last:
        return False, "no successful backup yet"
    age = ((now or datetime.now(timezone.utc)) - datetime.fromisoformat(last)).total_seconds()
    if age > cfg.max_age_seconds:
        return False, f"last successful backup is {int(age)}s old"
    return True, "ok"


def record_failure(cfg: Config, kind: str, exc: BackupError) -> None:
    status = read_status(cfg)
    try:
        cfg.backup_dir.mkdir(parents=True, exist_ok=True)
        write_status(cfg, **{f"last_{kind}_error": {"stage": exc.stage, "at": datetime.now(timezone.utc).isoformat()},
                             "consecutive_failures": int(status.get("consecutive_failures", 0)) + 1})
    except OSError:
        pass
    log(f"{kind}_failed", stage=exc.stage, error=str(exc))


def loop(cfg: Config, *, runner: Runner | None = None, sleep=time.sleep, clock=time.time,
         iterations: int | None = None) -> None:
    next_backup = next_restore = 0.0
    done = 0
    while iterations is None or done < iterations:
        now = clock()
        if now >= next_backup:
            try:
                run_backup(cfg, runner=runner)
            except BackupError as exc:
                record_failure(cfg, "backup", exc)
            next_backup = now + cfg.interval_seconds
        if cfg.identity_file and now >= next_restore:
            try:
                run_restore_check(cfg, runner=runner)
            except BackupError as exc:
                record_failure(cfg, "restore_check", exc)
            next_restore = now + cfg.restore_check_interval_seconds
        done += 1
        sleep(min(60, cfg.interval_seconds))


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    command = argv[0] if argv else "backup"
    cfg = Config.from_env()
    try:
        if command == "backup":
            run_backup(cfg)
        elif command == "restore-check":
            run_restore_check(cfg, artifact=Path(argv[1]) if len(argv) > 1 else None)
        elif command == "retention":
            log("retention", removed=apply_retention(cfg))
        elif command == "loop":
            loop(cfg)
        elif command == "health":
            ok, reason = health(cfg)
            print(reason)
            return 0 if ok else 1
        else:
            print(f"neznámý příkaz: {command}", file=sys.stderr)
            return 2
    except BackupError as exc:
        record_failure(cfg, "restore_check" if command == "restore-check" else "backup", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
