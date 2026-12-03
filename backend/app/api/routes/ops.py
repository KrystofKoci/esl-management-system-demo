"""
OPS-2: provozní endpointy.

- GET /api/health/live  — process liveness (žádné I/O, vždy 200, dokud proces obsluhuje requesty).
- GET /api/health/ready — readiness: DB `SELECT 1` + Redis `PING`; 503 pokud cokoliv selže.
  Alembic/schema kontrola záměrně NENÍ v readiness: rozdíl revize během
  rolling deploye by vyřadil API z provozu (restart smyčka), i když by
  zbytek fungoval. Je levně dostupná v /api/ops/status (`schema`).
- GET /api/ops/status   — admin-only (SUPER_ADMIN/TENANT_ADMIN) diagnostika
  Celery worker/beat/schedule/periodic tasků (viz app/services/ops_service.py).
  Nevrací tenant business data ani secrets (jen jména tasků, časy, počítadla).
"""
import logging

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user
from app.db.session import get_db
from app.services import ops_service

logger = logging.getLogger(__name__)

health_router = APIRouter(prefix="/api/health", tags=["health"])
router = APIRouter(prefix="/api/ops", tags=["ops"])

OPS_ROLES = ("SUPER_ADMIN", "TENANT_ADMIN")


@health_router.get("/live")
def live():
    return {"status": "alive"}


@health_router.get("/ready")
def ready(db: Session = Depends(get_db)):
    checks: dict[str, str] = {}
    try:
        db.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:  # noqa: BLE001
        logger.warning("readiness_database_failed", extra={"error_type": type(exc).__name__})
        checks["database"] = "error"
    try:
        client = ops_service.get_redis_client()
        try:
            client.ping()
        finally:
            client.close()
        checks["redis"] = "ok"
    except Exception as exc:  # noqa: BLE001
        logger.warning("readiness_redis_failed", extra={"error_type": type(exc).__name__})
        checks["redis"] = "error"

    is_ready = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"status": "ready" if is_ready else "not_ready", "checks": checks},
    )


def _require_ops_admin(current: CurrentUser = Depends(get_current_user)) -> CurrentUser:
    if current.role_name not in OPS_ROLES:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Pouze SUPER_ADMIN/TENANT_ADMIN")
    return current


@router.get("/status")
def ops_status(db: Session = Depends(get_db), _current: CurrentUser = Depends(_require_ops_admin)):
    from app.worker import celery_app
    # SEC-PROD-4: jen tenant-neutrální souhrn; plný platformní report přes `python -m app.ops_cli status`.
    return ops_service.tenant_safe_status(ops_service.build_ops_status(db, celery_app))
