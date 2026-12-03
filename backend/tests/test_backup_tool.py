"""
SEC-PROD-4: app/backup_tool.py — šifrované zálohy, retence, off-site, restore-check, health.
Bez skutečné DB i bez `age`: subprocess je nahrazen stubem, který simuluje pg_dump/age/psql.
"""
import json
import os
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from app import backup_tool as bt

PLAINTEXT = b"PGDMP-plaintext-dump-with-data"


class FakeTools:
    """Stub pro runner(args, capture_output=True, text=True)."""

    def __init__(self, fail: str | None = None, revision: str = "c0d1e2f3a4b5"):
        self.calls: list[list[str]] = []
        self.fail = fail
        self.revision = revision

    def __call__(self, args, **_kw):
        self.calls.append(list(args))
        tool = args[0]
        if tool == self.fail:
            return subprocess.CompletedProcess(args, 1, "", f"{tool}: simulated failure")
        if tool == "pg_dump":
            Path(args[args.index("-f") + 1]).write_bytes(PLAINTEXT)
        elif tool == "age" and "-R" in args:
            src = Path(args[-1]).read_bytes()
            Path(args[args.index("-o") + 1]).write_bytes(b"age-encryption.org/v1\n" + src[::-1])
        elif tool == "age" and "-d" in args:
            src = Path(args[-1]).read_bytes()
            Path(args[args.index("-o") + 1]).write_bytes(src.split(b"\n", 1)[1][::-1])
        elif tool == "psql":
            out = self.revision if "alembic_version" in args[-1] else "2"
            return subprocess.CompletedProcess(args, 0, out + "\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    def tools(self):
        return [c[0] for c in self.calls]


@pytest.fixture()
def cfg(tmp_path):
    keys = tmp_path / "keys"
    keys.mkdir()
    (keys / "recipients.txt").write_text("age1examplepublickey\n")
    (keys / "identity.txt").write_text("AGE-SECRET-KEY-EXAMPLE\n")
    return bt.Config(
        backup_dir=tmp_path / "backups", recipients_file=str(keys / "recipients.txt"),
        identity_file=str(keys / "identity.txt"), retention_days=14, keep_min=3, interval_seconds=3600,
        restore_check_interval_seconds=86400, offsite_dir="", offsite_command="", max_age_seconds=7200,
    )


def _files(cfg) -> set[str]:
    return {p.name for p in cfg.backup_dir.iterdir()}


# ------------------------------------------------------------------------------------------ backup
def test_backup_creates_only_encrypted_artifact_and_checksum(cfg):
    tools = FakeTools()
    result = bt.run_backup(cfg, runner=tools)
    assert tools.tools() == ["pg_dump", "age"]
    artifact = cfg.backup_dir / result["artifact"]
    assert artifact.name.startswith("esl_") and artifact.name.endswith(".dump.age")
    assert PLAINTEXT not in artifact.read_bytes()                     # šifrováno
    assert _files(cfg) == {artifact.name, artifact.name + ".sha256", "status.json"}  # žádný plaintext/workdir
    assert bt._sha256(artifact) in (cfg.backup_dir / (artifact.name + ".sha256")).read_text()
    # heslo DB nikdy v argv (libpq bere PGPASSWORD z prostředí)
    assert all(not a.startswith("--password") and "PGPASSWORD" not in a for call in tools.calls for a in call)
    assert bt.health(cfg) == (True, "ok")


def test_backup_refuses_without_recipients_and_never_writes_plaintext(cfg):
    cfg.recipients_file = ""
    tools = FakeTools()
    with pytest.raises(bt.BackupError) as exc:
        bt.run_backup(cfg, runner=tools)
    assert exc.value.stage == "config" and tools.calls == []


@pytest.mark.parametrize("failing, stage", [("pg_dump", "pg_dump"), ("age", "encrypt")])
def test_failed_backup_leaves_no_plaintext_or_partial(cfg, failing, stage):
    with pytest.raises(bt.BackupError) as exc:
        bt.run_backup(cfg, runner=FakeTools(fail=failing))
    assert exc.value.stage == stage
    assert not any(bt.ARTIFACT_SUFFIX in n or n.startswith(".work-") for n in _files(cfg))


def test_main_records_failure_and_health_turns_red(cfg, monkeypatch, capsys):
    monkeypatch.setattr(bt.Config, "from_env", classmethod(lambda cls, env=None: cfg))
    monkeypatch.setenv("PGPASSWORD", "Db-Pass-Never-Logged-123")
    monkeypatch.setattr(bt, "_default_runner", FakeTools(fail="pg_dump"))
    assert bt.main(["backup"]) == 1
    out = capsys.readouterr().out
    assert "backup_failed" in out and "Db-Pass-Never-Logged-123" not in out
    status = json.loads((cfg.backup_dir / "status.json").read_text())
    assert status["last_backup_error"]["stage"] == "pg_dump" and status["consecutive_failures"] == 1
    assert bt.main(["health"]) == 1
    # další úspěšná záloha stav vyčistí
    monkeypatch.setattr(bt, "_default_runner", FakeTools())
    assert bt.main(["backup"]) == 0 and bt.main(["health"]) == 0


def test_health_detects_stale_or_missing_backup(cfg):
    cfg.backup_dir.mkdir(parents=True)
    old = (datetime.now(timezone.utc) - timedelta(hours=5)).isoformat()
    bt.write_status(cfg, last_backup_success_at=old, last_backup_error=None)
    ok, reason = bt.health(cfg)
    assert not ok and "old" in reason
    assert bt.health(bt.Config(**{**cfg.__dict__, "backup_dir": cfg.backup_dir / "none"}))[0] is False


# ------------------------------------------------------------------------------------------ retention
def test_retention_removes_only_old_own_artifacts_and_keeps_minimum(cfg):
    cfg.backup_dir.mkdir(parents=True)
    now = time.time()
    names = []
    for i in range(6):  # 0..5 dní staré
        p = cfg.backup_dir / f"esl_2026010{i}T000000Z.dump.age"
        p.write_bytes(b"x")
        (cfg.backup_dir / (p.name + ".sha256")).write_text("h")
        ts = now - i * 86400 - 60
        os.utime(p, (ts, ts))
        names.append(p.name)
    foreign = cfg.backup_dir / "esl_manual_old.dump"          # ruční záloha jiným nástrojem
    foreign.write_bytes(b"y")
    os.utime(foreign, (now - 90 * 86400, now - 90 * 86400))
    cfg.retention_days, cfg.keep_min = 2, 2
    removed = bt.apply_retention(cfg, now=now)
    assert sorted(removed) == sorted(names[2:])               # starší než 2 dny (mimo 2 nejnovější)
    assert _files(cfg) == {names[0], names[0] + ".sha256", names[1], names[1] + ".sha256", foreign.name}
    assert bt.apply_retention(cfg, now=now) == []            # idempotentní

    cfg.retention_days, cfg.keep_min = 0, 5                   # keep_min má přednost před retencí
    assert bt.apply_retention(cfg, now=now) == []


# ------------------------------------------------------------------------------------------ off-site
def test_offsite_dir_and_command(cfg, tmp_path):
    offsite = tmp_path / "offsite"
    offsite.mkdir()
    cfg.offsite_dir = str(offsite)
    cfg.offsite_command = "uploader --to remote:esl {file}"
    tools = FakeTools()
    result = bt.run_backup(cfg, runner=tools)
    assert result["offsite"] == ["dir", "command"]
    assert {p.name for p in offsite.iterdir()} == {result["artifact"], result["artifact"] + ".sha256"}
    uploads = [c for c in tools.calls if c[0] == "uploader"]
    assert len(uploads) == 2 and uploads[0][-1].endswith(".dump.age") and "{file}" not in " ".join(uploads[0])


def test_offsite_failure_is_backup_failure(cfg, tmp_path):
    cfg.offsite_dir = str(tmp_path / "missing-mount")
    with pytest.raises(bt.BackupError) as exc:
        bt.run_backup(cfg, runner=FakeTools())
    assert exc.value.stage == "offsite"


# ------------------------------------------------------------------------------------------ restore-check
def test_restore_check_decrypts_restores_verifies_and_drops_temp_db(cfg):
    tools = FakeTools()
    bt.run_backup(cfg, runner=tools)
    tools.calls.clear()
    result = bt.run_restore_check(cfg, runner=tools)
    assert tools.tools() == ["age", "createdb", "pg_restore", "psql", "psql", "dropdb"]
    temp_db = tools.calls[1][-1]
    assert temp_db.startswith("esl_restore_check_") and tools.calls[-1][-1] == temp_db
    assert "--no-owner" in tools.calls[2] and "--exit-on-error" in tools.calls[2]
    assert result["alembic_revision"] == "c0d1e2f3a4b5" and result["tenants"] == "2"
    assert not any(n.startswith(".restore-") for n in _files(cfg))       # dešifrovaný dump smazán
    assert bt.read_status(cfg)["last_restore_check"]["artifact"] == result["artifact"]


def test_restore_check_failure_still_drops_temp_db(cfg):
    bt.run_backup(cfg, runner=FakeTools())
    tools = FakeTools(fail="pg_restore")
    with pytest.raises(bt.BackupError) as exc:
        bt.run_restore_check(cfg, runner=tools)
    assert exc.value.stage == "pg_restore" and tools.tools()[-1] == "dropdb"
    assert not any(n.startswith(".restore-") for n in _files(cfg))


def test_restore_check_rejects_tampered_artifact(cfg):
    result = bt.run_backup(cfg, runner=FakeTools())
    artifact = cfg.backup_dir / result["artifact"]
    artifact.write_bytes(artifact.read_bytes() + b"tamper")
    tools = FakeTools()
    with pytest.raises(bt.BackupError) as exc:
        bt.run_restore_check(cfg, runner=tools)
    assert exc.value.stage == "verify" and tools.calls == []


def test_restore_check_requires_identity_and_revision(cfg):
    bt.run_backup(cfg, runner=FakeTools())
    with pytest.raises(bt.BackupError):
        bt.run_restore_check(bt.Config(**{**cfg.__dict__, "identity_file": ""}), runner=FakeTools())
    with pytest.raises(bt.BackupError) as exc:
        bt.run_restore_check(cfg, runner=FakeTools(revision=""))
    assert exc.value.stage == "verify"


# ------------------------------------------------------------------------------------------ loop + image
def test_loop_runs_backup_and_restore_check_and_survives_failures(cfg):
    tools = FakeTools()
    bt.loop(cfg, runner=tools, sleep=lambda s: None, iterations=1)
    assert tools.tools() == ["pg_dump", "age", "age", "createdb", "pg_restore", "psql", "psql", "dropdb"]
    failing = FakeTools(fail="pg_dump")
    bt.loop(cfg, runner=failing, sleep=lambda s: None, iterations=1)   # nevyhodí výjimku
    assert bt.read_status(cfg)["last_backup_error"]["stage"] == "pg_dump"


def test_backup_image_contains_no_secrets_and_only_the_tool():
    dockerfile = (Path(__file__).resolve().parents[1] / "Dockerfile.backup").read_text(encoding="utf-8")
    assert "COPY app/__init__.py app/backup_tool.py ./app/" in dockerfile
    assert "USER backup" in dockerfile
    for forbidden in ("PGPASSWORD", "AGE-SECRET-KEY", "ENV POSTGRES", "identity.txt"):
        assert forbidden not in dockerfile


def test_config_from_env_defaults():
    c = bt.Config.from_env({"ESL_BACKUP_INTERVAL_SECONDS": "3600"})
    assert c.retention_days == 14 and c.keep_min == 7 and c.max_age_seconds == 3600 * 2 + 3600
    assert bt.Config.from_env({"ESL_BACKUP_KEEP_MIN": "0"}).keep_min == 1
