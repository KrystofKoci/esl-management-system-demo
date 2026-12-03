"""
DEPLOY-2: provozní CLI pro Docker healthchecks a ověření deploye.

    python -m app.ops_cli live                  # backend: GET /api/health/live (process liveness)
    python -m app.ops_cli worker                # worker: Celery ping PRÁVĚ tohoto uzlu (celery@<hostname>)
    python -m app.ops_cli beat                  # beat: OPS-2 Redis heartbeat z TOHOTO kontejneru, ne stale
    python -m app.ops_cli verify --since <ISO> [--wait 360] [--require-task-runs]
                                                # po deployi: stejná data jako /api/ops/status
    python -m app.ops_cli price-compliance --tenant <slug> [--enable --confirm ENABLE:<slug>] [--refresh]
                                                # 8A-2B-11B: zákonné náležitosti cenovky na tenant

Healthcheck příkazy záměrně NEimportují app.main/app.worker (startup guard,
registrace tasků) — jsou lehké a nezatěžují DB. `verify` čte DB + Redis přímo
(žádný HTTP admin token není potřeba) a vypisuje jen provozní metadata.
Exit code 0 = OK, 1 = problém.
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import time
import urllib.request
from datetime import datetime, timezone


def cmd_live(_args) -> int:
    try:
        with urllib.request.urlopen("http://127.0.0.1:8000/api/health/live", timeout=3) as resp:
            return 0 if resp.status == 200 else 1
    except Exception as exc:  # noqa: BLE001
        print(f"live: {type(exc).__name__}", file=sys.stderr)
        return 1


def cmd_worker(_args) -> int:
    from celery import Celery

    from app.core.config import settings

    probe = Celery("esl-healthcheck", broker=settings.CELERY_BROKER_URL)
    node = f"celery@{socket.gethostname()}"
    try:
        replies = probe.control.ping(destination=[node], timeout=5) or []
    except Exception as exc:  # noqa: BLE001
        print(f"worker: ping failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    ok = any(node in reply for reply in replies)
    if not ok:
        print(f"worker: {node} did not reply", file=sys.stderr)
    return 0 if ok else 1


def cmd_beat(_args) -> int:
    from app.services import ops_service

    try:
        hb = ops_service.read_beat_heartbeat(ops_service.get_redis_client())
    except Exception as exc:  # noqa: BLE001
        print(f"beat: redis error ({type(exc).__name__})", file=sys.stderr)
        return 1
    if hb is None:
        print("beat: heartbeat missing", file=sys.stderr)
        return 1
    if hb.get("hostname") != socket.gethostname():
        print("beat: heartbeat belongs to another beat instance", file=sys.stderr)
        return 1
    at = datetime.fromisoformat(hb["heartbeat_at"])
    age = (datetime.now(timezone.utc) - at).total_seconds()
    if age > ops_service.BEAT_HEARTBEAT_STALE_AFTER_SECONDS:
        print(f"beat: heartbeat stale ({age:.0f}s)", file=sys.stderr)
        return 1
    return 0


def _verify_once(since: datetime | None, require_task_runs: bool) -> tuple[bool, dict]:
    from app.db.session import SessionLocal
    from app.services import ops_service
    from app.worker import celery_app

    db = SessionLocal()
    try:
        status = ops_service.build_ops_status(db, celery_app)
    finally:
        db.close()
    beat, schedule, schema = status["beat"], status["schedule"], status["schema"]
    started = ops_service._parse_dt(beat.get("started_at"))
    checks = {
        "worker_reachable": status["worker"]["status"] == "reachable",
        "beat_present": beat["status"] == "present",
        "beat_started_after_deploy": since is None or (started is not None and started >= since),
        "schedule_match": schedule["schedule_match"] is True,
        "missing_entries_empty": beat["missing_entries"] == [],
        "schema_match": schema["match"] is True,
    }
    if require_task_runs:
        # Nový běh = task byl po deployi SPUŠTĚN novým workerem (beat -> broker -> worker
        # cesta funguje). Úspěch/chyby každého tasku ukazuje `periodic_tasks` níže.
        for task in status["periodic_tasks"]:
            run = ops_service._parse_dt(task["last_started_at"])
            checks[f"task_started:{task['entry']}"] = run is not None and (since is None or run >= since)
            checks[f"task_not_failing:{task['entry']}"] = not task["failing"]
    summary = {
        "checks": checks,
        "beat": {k: beat.get(k) for k in ("status", "started_at", "heartbeat_at", "runtime_fingerprint", "expected_fingerprint", "missing_entries")},
        "worker": status["worker"],
        "schema": schema,
        "periodic_tasks": {
            t["entry"]: {k: t[k] for k in ("last_started_at", "last_succeeded_at", "in_progress", "status", "warnings")}
            for t in status["periodic_tasks"]
        },
    }
    return all(checks.values()), summary


def cmd_verify(args) -> int:
    since = datetime.fromisoformat(args.since) if args.since else None
    if since is not None and since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    deadline = time.monotonic() + args.wait
    while True:
        ok, summary = _verify_once(since, args.require_task_runs)
        if ok or time.monotonic() >= deadline:
            print(json.dumps({"ok": ok, **summary}, indent=2, default=str))
            return 0 if ok else 1
        time.sleep(10)


def cmd_status(_args) -> int:
    """SEC-PROD-4: PLNÝ platformní ops report (napříč tenanty) — jen pro operátora s přístupem k hostu.
    Tenant-facing /api/ops/status vrací jen tenant-neutrální souhrn."""
    from app.db.session import SessionLocal
    from app.services import ops_service
    from app.worker import celery_app

    db = SessionLocal()
    try:
        summary = ops_service.build_ops_status(db, celery_app)
    finally:
        db.close()
    print(json.dumps(summary, indent=2, default=str))
    return 0 if summary.get("status") == "ok" else 1


def cmd_db_roles(_args) -> int:
    """SEC-PROD-4: idempotentní provisioning aplikační DB role (spouští migrate job jako owner)."""
    import os

    import psycopg2
    from sqlalchemy.engine.url import make_url

    from app.core.config import settings
    from app.db_roles import provision_app_role

    app_user = os.environ.get("ESL_DB_APP_USER", "").strip()
    app_password = os.environ.get("ESL_DB_APP_PASSWORD", "")
    if not app_user:
        print("db-roles: ESL_DB_APP_USER není nastaven — přeskočeno (runtime poběží pod owner účtem)", file=sys.stderr)
        return 1
    url = make_url(settings.DATABASE_URL)
    conn = psycopg2.connect(host=url.host, port=url.port or 5432, dbname=url.database,
                            user=url.username, password=url.password)
    try:
        for step in provision_app_role(conn, app_user=app_user, app_password=app_password,
                                       database=url.database, owner=url.username):
            print(f"db-roles: {step}")
    except ValueError as exc:
        print(f"db-roles: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()
    return 0


def cmd_encrypt_integration_secrets(args) -> int:
    """SEC-PROD-4: plaintext integration secrets -> šifrované. Default dry-run; --apply zapisuje."""
    from app.core import secret_box
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.security_tools import encrypt_integration_secrets

    db = SessionLocal()
    try:
        report = encrypt_integration_secrets(db, apply=args.apply)
    except secret_box.SecretBoxError as exc:
        print(f"encrypt-integration-secrets: {exc.code} (nastav INTEGRATION_ENCRYPTION_KEY)", file=sys.stderr)
        return 1
    finally:
        db.close()
    print(json.dumps({"mode": "apply" if args.apply else "dry-run", **report.as_dict()}, indent=2))
    return 0 if not report.failed_integrations else 1


def cmd_audit_secrets(args) -> int:
    """SEC-PROD-4: skener historických audit secrets. Default dry-run; --apply rediguje jen citlivé klíče."""
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.security_tools import scan_audit_secrets

    db = SessionLocal()
    try:
        report = scan_audit_secrets(db, apply=args.apply)
    finally:
        db.close()
    out = report.as_dict()
    out["row_ids"] = out["row_ids"][:200]
    print(json.dumps({"mode": "apply" if args.apply else "dry-run", **out}, indent=2))
    return 0


def cmd_render_retention(args) -> int:
    """PERF-2D: retence obrazových dat historických renderů. Default dry-run; --apply jen s
    RENDER_RETENTION_ENABLED=true (jinak exit 1). Nemaže řádky — jen image_base64 způsobilých renderů."""
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services.render_retention import prune_render_images

    db = SessionLocal()
    try:
        report = prune_render_images(db, retention_days=args.days, failed_keep_days=args.failed_keep_days,
                                     dry_run=not args.apply)
    except PermissionError as exc:
        print(json.dumps({"mode": "apply", "error": str(exc)}))
        return 1
    finally:
        db.close()
    print(json.dumps(report, indent=2))
    return 0


def cmd_display_state_report(_args) -> int:
    """8A-2B-5: přesné počty stavu displeje + kontrola invariantu "žádné falešné IN_SYNC" (exit 1 při porušení)."""
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services.display_state_service import display_state_report

    db = SessionLocal()
    try:
        report = display_state_report(db)
    finally:
        db.close()
    print(json.dumps(report, indent=2))
    return 1 if report["false_in_sync"] else 0


def cmd_bootstrap_display_state(args) -> int:
    """8A-2B-5: NO-SEND doplnění desired otisku zařízením bez něj (viz display_state_service).
    Default dry-run; nikdy neposílá obsah na hardware ani nezakládá update job."""
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services.display_state_service import bootstrap_display_state, display_state_report

    db = SessionLocal()
    try:
        before = display_state_report(db)
        result = bootstrap_display_state(db, apply=args.apply, batch_size=args.batch_size, limit=args.limit)
        after = display_state_report(db)
    finally:
        db.close()
    print(json.dumps({"bootstrap": result, "before": before, "after": after}, indent=2))
    return 1 if after["false_in_sync"] else 0


def cmd_data_retention(args) -> int:
    """8A-SCALE-1G: retence provozních dat. Výchozí DRY-RUN; --apply jen s RETENTION_ENABLED=true; --set nastaví lhůty
    tenantu (např. --tenant demo --set operations_days=60 --set events_days=0)."""
    from app.core.config import settings
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services import data_retention_service, stuck_items  # noqa: F401
    from sqlalchemy import text as _text

    db = SessionLocal()
    try:
        tenant_id = None
        if args.tenant:
            tenant_id = db.execute(_text("SELECT id FROM tenants WHERE slug = :s"), {"s": args.tenant}).scalar()
            db.rollback()
            if tenant_id is None:
                print(json.dumps({"error": f"tenant {args.tenant} neexistuje"}))
                return 1
        if args.set:
            if tenant_id is None:
                print(json.dumps({"error": "--set vyžaduje --tenant"}))
                return 1
            config = dict(item.split("=", 1) for item in args.set)
            print(json.dumps({"tenant": args.tenant, "config": data_retention_service.configure(db, tenant_id, config)}))
            return 0
        if args.apply and not settings.RETENTION_ENABLED:
            print(json.dumps({"mode": "apply", "error": "RETENTION_ENABLED=false — retenční mazání je v tomto prostředí vypnuté"}))
            return 1
        report = data_retention_service.run(db, dry_run=not args.apply, tenant_id=tenant_id)
    finally:
        db.close()
    print(json.dumps(report, ensure_ascii=False, default=str))
    return 0


def cmd_close_stuck_items(args) -> int:
    """8A-SCALE-1G: uzavře PROCESSING položky tenantu uvízlé před opravou ADR 8A-SCALE-1F/12 (RUNBOOK). Výchozí dry-run."""
    from datetime import timedelta

    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services import stuck_items

    db = SessionLocal()
    try:
        report = stuck_items.close(db, args.tenant, older_than=timedelta(minutes=args.older_than_minutes), apply=args.apply)
    finally:
        db.close()
    print(json.dumps(report, ensure_ascii=False, default=str))
    return 0


def cmd_privacy_retention(args) -> int:
    """8A-2B-12B: retence osobních údajů. Výchozí DRY-RUN (jen počty); --apply jen s RETENTION_ENABLED=true."""
    from app.core.config import settings
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services import privacy_service

    if args.apply and not settings.RETENTION_ENABLED:
        print(json.dumps({"mode": "apply", "error": "RETENTION_ENABLED=false — retenční mazání je v tomto prostředí vypnuté"}))
        return 1
    db = SessionLocal()
    try:
        report = privacy_service.run_retention(db, dry_run=not args.apply)
    finally:
        db.close()
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


def cmd_encrypt_mfa_secrets(args) -> int:
    """8A-2B-12B: tajemství MFA čitelná nebo zašifrovaná starým klíčem -> aktivní klíč. Default dry-run; --apply zapisuje."""
    from app.core import secret_box
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services import mfa_service

    db = SessionLocal()
    try:
        report = mfa_service.reencrypt_secrets(db, apply=args.apply)
    except secret_box.SecretBoxError as exc:
        print(f"encrypt-mfa-secrets: {exc.code} (nastav INTEGRATION_ENCRYPTION_KEY)", file=sys.stderr)
        return 1
    finally:
        db.close()
    print(json.dumps({"mode": "apply" if args.apply else "dry-run", **report}, indent=2))
    return 0 if not report["failed"] else 1


def cmd_mfa_reset(args) -> int:
    """
    8A-2B-12B: NOUZOVÝ reset MFA — jen z příkazové řádky uvnitř backend kontejneru (nikdy přes HTTP). Pro případ, kdy
    tenant nemá jiného správce, který by reset udělal v aplikaci. Vyžaduje přesné potvrzení `--confirm RESET-MFA:<e-mail>`.
    Zruší tajemství a záložní kódy, odhlásí uživatele ze všech zařízení a zapíše bezpečnostní událost MFA_RESET
    (origin CLI). Uživatel s povinným MFA projde při dalším přihlášení zápisem znovu.
    """
    import getpass

    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.models.auth import User
    from app.models.tenant import Tenant
    from app.services import mfa_service, security_events, session_service

    email = args.email.strip().lower()
    expected = f"RESET-MFA:{email}"
    if args.confirm != expected:
        print(f"mfa-reset: chybí potvrzení. Spusťte znovu s --confirm {expected}", file=sys.stderr)
        return 1
    db = SessionLocal()
    try:
        tenant = db.query(Tenant).filter(Tenant.slug == args.tenant).first()
        user = db.query(User).filter(User.tenant_id == tenant.id, User.email == email).first() if tenant else None
        if user is None:
            print("mfa-reset: uživatel nenalezen (tenant + e-mail)", file=sys.stderr)
            return 1
        was_enabled = bool(user.mfa_enabled)
        mfa_service.reset(db, user)
        revoked = session_service.revoke_all_for_user(db, user.id, "mfa_reset_cli")
        db.commit()
        security_events.emit(
            db, security_events.MFA_RESET, tenant_id=user.tenant_id, entity_type="User", entity_id=str(user.id),
            details={"via": "ops_cli", "emergency": True, "was_enabled": was_enabled, "sessions_revoked": revoked,
                     "operator": getpass.getuser(), "host": socket.gethostname(), "reason": (args.reason or "")[:200]},
        )
        print(json.dumps({"mfa_reset": True, "user_id": str(user.id), "was_enabled": was_enabled, "sessions_revoked": revoked}))
        return 0
    finally:
        db.close()


def cmd_price_compliance(args) -> int:
    """8A-2B-11B: zákonné náležitosti cenovky NA TENANT. Bez přepínačů jen vypíše stav. --enable / --disable,
    --source, --timezone a --config-file mění konfiguraci (audit); --refresh založí update joby pro cenovky tenantu
    (dorovnání jde přes dispatcher). Zapnutí vyžaduje --confirm ENABLE:<slug>."""
    from app.db.session import SessionLocal
    import app.models  # noqa: F401
    from app.services import price_compliance_service

    db = SessionLocal()
    try:
        tenant = price_compliance_service.tenant_by_slug(db, args.tenant)
        if tenant is None:
            print(json.dumps({"error": f"tenant {args.tenant!r} neexistuje"}))
            return 1
        report: dict = {"tenant": tenant.slug}
        change = args.enable or args.disable or args.source or args.timezone is not None or args.config_file
        if args.enable and args.confirm != f"ENABLE:{tenant.slug}":
            print(json.dumps({"error": f"zapnutí vyžaduje --confirm ENABLE:{tenant.slug}"}))
            return 1
        if args.publish_templates:
            from app.seed import publish_compliance_templates

            report["templates"] = publish_compliance_templates(db, tenant)
        if change:
            config = None
            if args.config_file:
                with open(args.config_file, encoding="utf-8") as handle:
                    config = json.load(handle)
            kwargs = {} if args.timezone is None else {"timezone_name": args.timezone}
            try:
                report["configure"] = price_compliance_service.configure(
                    db, tenant.id, enabled=True if args.enable else (False if args.disable else None),
                    reference_source=args.source, config=config, **kwargs)
            except ValueError as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 1
        if args.refresh:
            report["refresh"] = price_compliance_service.refresh_labels(db, tenant.id, batch=args.batch)
        report["status"] = price_compliance_service.status(db, tenant.id)
    finally:
        db.close()
    print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.ops_cli")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("live")
    sub.add_parser("worker")
    sub.add_parser("beat")
    verify = sub.add_parser("verify")
    verify.add_argument("--since", help="ISO čas začátku deploye (UTC); beat.started_at i task běhy musí být novější")
    verify.add_argument("--wait", type=int, default=0, help="opakovat až N sekund, než všechny kontroly projdou")
    verify.add_argument("--require-task-runs", action="store_true",
                        help="každý beat task musí být po --since spuštěn a nesmí být ve stavu failing")
    sub.add_parser("status")
    sub.add_parser("db-roles")
    enc = sub.add_parser("encrypt-integration-secrets")
    enc.add_argument("--apply", action="store_true", help="skutečně zašifrovat (jinak jen dry-run počty)")
    aud = sub.add_parser("audit-secrets")
    aud.add_argument("--apply", action="store_true", help="skutečně redigovat (jinak jen dry-run počty)")
    ret = sub.add_parser("render-retention")
    ret.add_argument("--apply", action="store_true",
                     help="skutečně vyčistit image_base64 (jen s RENDER_RETENTION_ENABLED=true; jinak dry-run)")
    ret.add_argument("--days", type=int, default=None, help="minimální stáří renderu (výchozí RENDER_RETENTION_DAYS)")
    ret.add_argument("--failed-keep-days", type=int, default=None,
                     help="ochrana renderů FAILED položek (výchozí RENDER_RETENTION_FAILED_KEEP_DAYS)")
    sub.add_parser("display-state-report")
    boot = sub.add_parser("bootstrap-display-state")
    boot.add_argument("--apply", action="store_true", help="skutečně zapsat desired otisky (jinak jen dry-run počty)")
    boot.add_argument("--batch-size", type=int, default=200)
    boot.add_argument("--limit", type=int, default=None, help="nejvýše N zařízení v tomto běhu")
    dret = sub.add_parser("data-retention")
    dret.add_argument("--apply", action="store_true", help="skutečně smazat (jen s RETENTION_ENABLED=true); jinak dry-run")
    dret.add_argument("--tenant", help="slug tenantu (jen tento tenant / cíl --set)")
    dret.add_argument("--set", action="append", help="lhůta tenantu kategorie_days=N (0 = vypnuto)")
    stuck = sub.add_parser("close-stuck-items")
    stuck.add_argument("--tenant", required=True, help="slug tenantu")
    stuck.add_argument("--older-than-minutes", type=int, default=60)
    stuck.add_argument("--apply", action="store_true", help="skutečně uzavřít; jinak dry-run")
    priv = sub.add_parser("privacy-retention")
    priv.add_argument("--apply", action="store_true", help="skutečně provést (jen s RETENTION_ENABLED=true); jinak dry-run")
    mfa_keys = sub.add_parser("encrypt-mfa-secrets")
    mfa_keys.add_argument("--apply", action="store_true", help="skutečně přešifrovat (jinak jen dry-run počty)")
    reset = sub.add_parser("mfa-reset")
    reset.add_argument("--tenant", required=True, help="slug tenantu")
    reset.add_argument("--email", required=True, help="e-mail uživatele")
    reset.add_argument("--confirm", default="", help="přesně RESET-MFA:<e-mail>")
    reset.add_argument("--reason", default="", help="důvod (do bezpečnostní události)")
    comp = sub.add_parser("price-compliance")
    comp.add_argument("--tenant", required=True, help="slug tenantu")
    switch = comp.add_mutually_exclusive_group()
    switch.add_argument("--enable", action="store_true", help="zapnout náležitosti (vyžaduje --confirm ENABLE:<slug>)")
    switch.add_argument("--disable", action="store_true", help="vypnout náležitosti")
    comp.add_argument("--confirm", default="", help="přesně ENABLE:<slug>")
    comp.add_argument("--source", choices=("PLATFORM", "ERP"), default=None, help="zdroj referenční ceny")
    comp.add_argument("--timezone", default=None, help="časové pásmo tenantu (prázdné = výchozí)")
    comp.add_argument("--config-file", default=None, help="JSON s konfigurací kategorií")
    comp.add_argument("--publish-templates", action="store_true",
                      help="publikovat varianty kanonických šablon tenantu se zákonnými náležitostmi (nová verze)")
    comp.add_argument("--refresh", action="store_true", help="založit update joby pro cenovky tenantu")
    comp.add_argument("--batch", type=int, default=500, help="zařízení na jeden update job")
    args = parser.parse_args(argv)
    return {
        "price-compliance": cmd_price_compliance,
        "privacy-retention": cmd_privacy_retention, "data-retention": cmd_data_retention,
        "close-stuck-items": cmd_close_stuck_items, "mfa-reset": cmd_mfa_reset, "encrypt-mfa-secrets": cmd_encrypt_mfa_secrets,
        "display-state-report": cmd_display_state_report, "bootstrap-display-state": cmd_bootstrap_display_state,
        "live": cmd_live, "worker": cmd_worker, "beat": cmd_beat, "verify": cmd_verify, "status": cmd_status,
        "db-roles": cmd_db_roles, "encrypt-integration-secrets": cmd_encrypt_integration_secrets,
        "audit-secrets": cmd_audit_secrets, "render-retention": cmd_render_retention,
    }[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
