#!/usr/bin/env python3
"""
E2E-2: runner izolovaného Playwright E2E stacku (Python 3.10+, jen standardní knihovna).

    Windows CMD:  python scripts\\e2e.py                 (P0 = celá suite)
                  python scripts\\e2e.py --suite smoke
    Linux/macOS:  python3 scripts/e2e.py [--suite smoke|p0]

Kroky: 1) vygeneruje jednorázové secrets (.env.e2e)  2) build image  3) DB + Redis
4) migrate  5) seed  6) aplikační služby  7) čekání na health  8) Playwright
9) report zůstává v e2e-artifacts/ (i při selhání)  10) VŽDY `down -v` jen projektu esl-e2e
11) exit code = exit code Playwrightu (infrastrukturní chyba = 2, safety guard = 3).

Safety guardy (před každým destruktivním krokem, fail closed):
- compose project name přesně `esl-e2e`, compose soubor docker-compose.e2e.yml,
- lokální docker endpoint (žádný vzdálený DOCKER_HOST / context),
- rozvinutá konfigurace: ENVIRONMENT=e2e, DB `esl_e2e` na `db-e2e`, Redis `redis-e2e`,
  žádné dev/prod DB URL, NOTIFY_EMAIL_ENABLED=false, žádné named volumes, žádné host porty
  (kromě volitelného 127.0.0.1:18443 s --debug-port), baseURL testů pevně https://proxy-e2e.
Secrets se nikdy nevypisují.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

PROJECT = "esl-e2e"
ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = ROOT / "docker-compose.e2e.yml"
DEBUG_FILE = ROOT / "docker-compose.e2e.debug.yml"
ENV_FILE = ROOT / ".env.e2e"
ARTIFACTS = ROOT / "e2e-artifacts"
E2E_ENV_TS = ROOT / "frontend" / "e2e" / "support" / "env.ts"

DB_NAME = "esl_e2e"
DB_HOST = "db-e2e"
REDIS_HOST = "redis-e2e"
DEBUG_PORT = "18443"
FORBIDDEN_HOST_PORTS = {"3000", "8000", "5432", "6379"}
FORBIDDEN_DB_NAMES = {"esl_management", "esl_management_test"}
APP_SERVICES = ["backend", "frontend", "celery_worker", "celery_worker_dispatch", "celery_worker_hardware", "celery_beat", "proxy-e2e"]
SECRET_KEYS = ["POSTGRES_PASSWORD", "REDIS_PASSWORD", "JWT_SECRET_KEY", "E2E_USER_PASSWORD", "E2E_MFA_SECRET"]
HEALTH_TIMEOUT_S = 300

EXIT_INFRA = 2
EXIT_GUARD = 3


class GuardError(RuntimeError):
    pass


def log(msg: str) -> None:
    print(f"[e2e] {msg}", flush=True)


def compose_base(debug: bool) -> list[str]:
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE)]
    if debug:
        cmd += ["-f", str(DEBUG_FILE)]
    return cmd + ["--env-file", str(ENV_FILE), "--profile", "runner"]


def child_env() -> dict[str, str]:
    """Prostředí pro docker compose: shell nesmí přepsat E2E secrets ani cíl compose projektu."""
    env = dict(os.environ)
    for key in SECRET_KEYS + ["COMPOSE_PROJECT_NAME", "COMPOSE_FILE", "COMPOSE_PROFILES", "DATABASE_URL",
                              "PLAYWRIGHT_BASE_URL", "BASE_URL", "E2E_BASE_URL"]:
        env.pop(key, None)
    return env


def run(cmd: list[str], *, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    result = subprocess.run(
        cmd, cwd=ROOT, env=child_env(), text=True, encoding="utf-8", errors="replace",
        stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None,
    )
    if check and result.returncode != 0:
        detail = (result.stderr or "").strip()[-2000:] if capture else ""
        raise RuntimeError(f"příkaz selhal ({result.returncode}): {' '.join(cmd[:6])} … {detail}")
    return result


# ------------------------------------------------------------------------------------------ secrets
def write_env_file() -> None:
    values = {
        "POSTGRES_PASSWORD": secrets.token_hex(24),
        "REDIS_PASSWORD": secrets.token_hex(24),
        "JWT_SECRET_KEY": secrets.token_urlsafe(48),
        "E2E_USER_PASSWORD": "E2e-" + secrets.token_urlsafe(18),
        # 8A-2B-12A: TOTP tajemství správcovských účtů seedu (base32, 160 bitů) — jen pro tento běh.
        "E2E_MFA_SECRET": base64.b32encode(secrets.token_bytes(20)).decode("ascii"),
    }
    ENV_FILE.write_text("".join(f"{k}={v}\n" for k, v in values.items()), encoding="utf-8")
    log(f"secrets vygenerovány do {ENV_FILE.name} (jednorázové, nevypisují se, v .gitignore)")


# ------------------------------------------------------------------------------------------ guards
def guard_docker_endpoint() -> None:
    host = os.environ.get("DOCKER_HOST", "")
    if host and not host.startswith(("npipe://", "unix://")):
        raise GuardError("DOCKER_HOST míří na vzdálený daemon — E2E smí běžet jen na lokálním Dockeru")
    endpoint = run(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                   capture=True).stdout.strip()
    if not endpoint.startswith(("npipe://", "unix://")):
        raise GuardError("aktivní docker context není lokální — E2E smí běžet jen na lokálním Dockeru")


def guard_base_url() -> None:
    for name in ("PLAYWRIGHT_BASE_URL", "BASE_URL", "E2E_BASE_URL"):
        if os.environ.get(name):
            raise GuardError(f"{name} je nastavené — cíl E2E testů nelze přepsat")
    source = E2E_ENV_TS.read_text(encoding="utf-8")
    if 'export const E2E_HOST = "proxy-e2e";' not in source or "E2E_BASE_URL = `https://${E2E_HOST}`" not in source:
        raise GuardError("frontend/e2e/support/env.ts nemá pevný cíl https://proxy-e2e")


def _env_of(service: dict) -> dict[str, str]:
    env = service.get("environment") or {}
    if isinstance(env, list):
        env = dict(item.split("=", 1) for item in env if "=" in item)
    return {k: ("" if v is None else str(v)) for k, v in env.items()}


def guard_compose_config(debug: bool) -> None:
    if COMPOSE_FILE.name != "docker-compose.e2e.yml" or not COMPOSE_FILE.is_file():
        raise GuardError("chybí docker-compose.e2e.yml")
    raw = run(compose_base(debug) + ["config", "--format", "json"], capture=True).stdout
    config = json.loads(raw)
    problems: list[str] = []

    if config.get("name") != PROJECT:
        problems.append(f"compose project name není přesně '{PROJECT}'")
    if config.get("volumes"):
        problems.append("E2E compose nesmí mít named volumes (down -v by mazal víc než E2E)")

    services: dict = config.get("services") or {}
    for required in ["db-e2e", "redis-e2e", "migrate", "e2e-seed", *APP_SERVICES, "playwright"]:
        if required not in services:
            problems.append(f"chybí služba {required}")

    for name, svc in services.items():
        env = _env_of(svc)
        for key, value in env.items():
            if any(db in value for db in FORBIDDEN_DB_NAMES):
                problems.append(f"{name}.{key} odkazuje na dev/test DB")
        if "DATABASE_URL" in env:
            parts = urlsplit(env["DATABASE_URL"].replace("postgresql+psycopg2", "postgresql"))
            if parts.hostname != DB_HOST or parts.path.lstrip("/") != DB_NAME:
                problems.append(f"{name}.DATABASE_URL nemíří na {DB_HOST}/{DB_NAME}")
        for key in ("REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"):
            if key in env and urlsplit(env[key]).hostname != REDIS_HOST:
                problems.append(f"{name}.{key} nemíří na {REDIS_HOST}")
        if "ENVIRONMENT" in env and env["ENVIRONMENT"] != "e2e":
            problems.append(f"{name}.ENVIRONMENT není e2e")
        if env.get("NOTIFY_EMAIL_ENABLED", "false").lower() != "false":
            problems.append(f"{name}.NOTIFY_EMAIL_ENABLED není false")
        for port in svc.get("ports") or []:
            published = str(port.get("published", "")) if isinstance(port, dict) else str(port)
            host_ip = port.get("host_ip", "") if isinstance(port, dict) else ""
            allowed = debug and name == "proxy-e2e" and published == DEBUG_PORT and host_ip == "127.0.0.1"
            if not allowed or published in FORBIDDEN_HOST_PORTS:
                problems.append(f"{name} publikuje host port {host_ip or '*'}:{published}")
        for vol in svc.get("volumes") or []:
            if vol.get("type") == "volume":
                problems.append(f"{name} používá named volume {vol.get('source')}")
            if vol.get("type") == "bind":
                src = Path(vol.get("source", "")).resolve()
                if src not in (ROOT / "deploy" / "caddy" / "Caddyfile", ARTIFACTS.resolve()):
                    problems.append(f"{name} bind mount mimo povolené cesty")

    for backend_like in ["backend", "celery_worker", "celery_worker_dispatch", "celery_worker_hardware", "celery_beat", "migrate", "e2e-seed"]:
        env = _env_of(services.get(backend_like, {}))
        if env.get("ENVIRONMENT") != "e2e" or env.get("ESL_E2E_STACK") != PROJECT:
            problems.append(f"{backend_like} nemá ENVIRONMENT=e2e a ESL_E2E_STACK={PROJECT}")
    db_env = _env_of(services.get("db-e2e", {}))
    if db_env.get("POSTGRES_DB") != DB_NAME:
        problems.append(f"db-e2e POSTGRES_DB není {DB_NAME}")

    if problems:
        raise GuardError("; ".join(sorted(set(problems))))
    log("safety guard OK: project esl-e2e, ENVIRONMENT=e2e, DB esl_e2e@db-e2e, redis-e2e, "
        "žádné named volumes ani standardní host porty, SMTP vypnuté, baseURL https://proxy-e2e")


# ------------------------------------------------------------------------------------------ stack
def compose_down(debug: bool) -> None:
    """VÝHRADNĚ projekt esl-e2e (guard ověřil, že nemá named volumes) — dev/prod netknuté."""
    if not ENV_FILE.exists():
        write_env_file()
    run(compose_base(debug) + ["down", "-v", "--remove-orphans", "--timeout", "20"], check=False)


def service_states(debug: bool) -> dict[str, tuple[str, str]]:
    out = run(compose_base(debug) + ["ps", "--all", "--format", "json"], capture=True).stdout.strip()
    if out.startswith("["):
        rows = json.loads(out)
    else:
        rows = [json.loads(line) for line in out.splitlines() if line.strip()]
    return {r.get("Service"): (r.get("State", ""), r.get("Health", "")) for r in rows}


def wait_healthy(debug: bool) -> None:
    deadline = time.monotonic() + HEALTH_TIMEOUT_S
    while True:
        states = service_states(debug)
        pending = [s for s in APP_SERVICES if states.get(s, ("", ""))[1] != "healthy"]
        dead = [s for s in APP_SERVICES if states.get(s, ("", ""))[0] in ("exited", "dead")]
        if dead:
            raise RuntimeError(f"služby spadly: {', '.join(dead)}")
        if not pending:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"služby nejsou healthy do {HEALTH_TIMEOUT_S} s: {', '.join(pending)}")
        time.sleep(2)


def save_logs(debug: bool) -> None:
    ARTIFACTS.mkdir(exist_ok=True)
    result = run(compose_base(debug) + ["logs", "--no-color", "--timestamps"], check=False, capture=True)
    (ARTIFACTS / "stack.log").write_text((result.stdout or "") + (result.stderr or ""), encoding="utf-8")


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")
    parser = argparse.ArgumentParser(description="Izolovaný Playwright E2E stack (esl-e2e).")
    parser.add_argument("--suite", choices=["p0", "smoke"], default="p0")
    parser.add_argument("--no-build", action="store_true", help="přeskočit build image (použít existující esl-e2e-*)")
    parser.add_argument("--debug-port", action="store_true", help=f"publikovat proxy na 127.0.0.1:{DEBUG_PORT}")
    parser.add_argument("--keep-logs", action="store_true", help="uložit logy stacku i při úspěchu")
    parser.add_argument("playwright_args", nargs=argparse.REMAINDER, help="další argumenty pro playwright test (za --)")
    args = parser.parse_args()
    debug = args.debug_port
    extra = [a for a in args.playwright_args if a != "--"]

    timings: list[tuple[str, float]] = []
    t0 = time.monotonic()

    def step(name: str, fn) -> None:
        start = time.monotonic()
        log(f"--> {name}")
        fn()
        timings.append((name, time.monotonic() - start))

    exit_code = EXIT_INFRA
    stack_touched = False
    try:
        # Guardy PŘED jakýmkoli destruktivním krokem (i před úvodním úklidem).
        write_env_file()
        guard_docker_endpoint()
        guard_base_url()
        guard_compose_config(debug)

        stack_touched = True
        step("úklid případného předchozího E2E stacku (down -v, jen esl-e2e)", lambda: compose_down(debug))
        if ARTIFACTS.exists():
            shutil.rmtree(ARTIFACTS)
        ARTIFACTS.mkdir()

        base = compose_base(debug)
        if not args.no_build:
            step("build image (backend, frontend prod, playwright runner)", lambda: run(base + ["build"]))
        step("start PostgreSQL + Redis (E2E)", lambda: run(base + ["up", "-d", "--wait", "db-e2e", "redis-e2e"]))
        step("migrate (alembic upgrade head)", lambda: run(base + ["run", "--rm", "migrate"]))
        step("seed (app.e2e.seed, fail-closed guard)", lambda: run(base + ["run", "--rm", "e2e-seed"]))
        step("start aplikačních služeb", lambda: run(base + ["up", "-d", *APP_SERVICES]))
        step("čekání na health (backend, frontend, worker, beat, proxy)", lambda: wait_healthy(debug))

        grep = ["--grep", "@smoke"] if args.suite == "smoke" else []
        log(f"--> Playwright ({args.suite})")
        start = time.monotonic()
        result = run(base + ["run", "--rm", "playwright", "npx", "playwright", "test", *grep, *extra], check=False)
        timings.append((f"Playwright {args.suite}", time.monotonic() - start))
        exit_code = result.returncode
        if exit_code != 0 or args.keep_logs:
            save_logs(debug)
    except GuardError as exc:
        log(f"SAFETY GUARD ODMÍTL BĚH: {exc}")
        exit_code = EXIT_GUARD
    except KeyboardInterrupt:
        log("přerušeno uživatelem")
        exit_code = 130
    except Exception as exc:  # noqa: BLE001 — infrastrukturní chyba; stack se stejně uklidí
        log(f"INFRASTRUKTURNÍ CHYBA: {exc}")
        if stack_touched:
            save_logs(debug)
        exit_code = EXIT_INFRA
    finally:
        if stack_touched:
            log("--> down -v (jen projekt esl-e2e)")
            compose_down(debug)
        ENV_FILE.unlink(missing_ok=True)

    for name, seconds in timings:
        log(f"   {seconds:7.1f} s  {name}")
    log(f"celkem {time.monotonic() - t0:.1f} s; artefakty: {ARTIFACTS} (playwright-report/index.html)")
    log(f"VÝSLEDEK: {'PASS' if exit_code == 0 else 'FAIL'} (exit code {exit_code})")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
