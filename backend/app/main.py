import logging
import math
import re
import time
import uuid

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.core.logging_config import bind_context, configure_logging, reset_context

configure_logging()

from app.core.production_guard import enforce_production_guard  # noqa: E402

# DEPLOY-2: v ENVIRONMENT=production odmítne start při nebezpečné konfiguraci
# nebo DB schématu, které neodpovídá kódu (mimo production no-op).
enforce_production_guard(check_schema=True)

from app.api.routes import auth, products, stores, esl, audit, integrations, dashboard, locations, users, campaigns, ops, notifications, esl_simulator, provider_connections, gateways, hardware_operations, store_summary  # noqa: E402
from app.api.routes import auth_mfa  # noqa: E402
from app.api.routes import inbox, pos_comparison, price_evidence, store_mode as store_mode_routes  # noqa: E402
from app.core import security_headers  # noqa: E402
from app.core.body_limit import TOO_LARGE_DETAIL, BodySizeLimitMiddleware, limit_for  # noqa: E402
from app.hardware.store_mode import StoreModeBlocked  # noqa: E402
from app.services.simulator_access import simulator_controls_enabled  # noqa: E402

logger = logging.getLogger("app.http")

# Klientem dodané X-Request-ID se převezme jen v bezpečném tvaru (žádné
# nové řádky/řídicí znaky do logu, max délka = AuditLog.request_id String(64)).
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._:\-]{1,64}$")

app = FastAPI(
    title=settings.APP_NAME,
    description="ESL Management System — multi-tenant SaaS pro správu elektronických cenovek",
    version="0.1.0",
    swagger_ui_parameters={"persistAuthorization": True},
    # DEPLOY-2: ENABLE_API_DOCS (default: dev zapnuto, production vypnuto).
    docs_url="/docs" if settings.api_docs_enabled else None,
    redoc_url="/redoc" if settings.api_docs_enabled else None,
    openapi_url="/openapi.json" if settings.api_docs_enabled else None,
)

# DEPLOY-2: production je same-origin přes reverse proxy -> CORS_ORIGINS=[] a
# middleware se vůbec nepřidá. Dev (localhost:3000 -> :8000) beze změny.
# Wildcard/localhost/http originy v production odmítne startup guard.
if settings.CORS_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.CORS_ORIGINS,
        # 8A-2B-12A: jen explicitní originy (výše), metody a hlavičky. Přihlášení nese hlavička Authorization, ne cookie,
        # proto bez `allow_credentials` — prohlížeč cizímu originu nepřiloží nic, co by šlo zneužít.
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Request-ID", "If-None-Match"],
        expose_headers=["X-Request-ID", "Retry-After", "ETag", "Content-Disposition"],
        max_age=600,
    )


# 8A-2B-12B: limit skutečně přijatých bajtů těla (i chunked bez Content-Length), viz app/core/body_limit.py. Přidaný
# PŘED request_id middleware = blíž k aplikaci: 413 z čtení těla tak projde běžnou cestou (hlavičky, log, request ID).
app.add_middleware(BodySizeLimitMiddleware)


@app.middleware("http")
async def request_id_middleware(request: Request, call_next):
    """
    Každý request dostane request_id pro trasovatelnost User -> API -> Job -> Gateway -> ESL (spec bod 39).

    OPS-2:
    - request_id jde do logovacího kontextu (každý log řádek během requestu ho
      nese) a do Celery message headers tasků publikovaných v tomto requestu
      (app/core/celery_observability.py).
    - Jeden strukturovaný `http_request` log řádek na request: method, path
      BEZ query stringu, status, duration_ms, tenant_id/user_id (pokud
      get_current_user ověřil identitu). Žádné headers/body/query.
    - Neošetřená výjimka: traceback jen do logu, klient dostane 500 JSON s
      request_id a bez tracebacku.
    """
    incoming = request.headers.get("X-Request-ID")
    request_id = incoming if incoming and _REQUEST_ID_RE.match(incoming) else str(uuid.uuid4())
    request.state.request_id = request_id
    tokens = bind_context(request_id=request_id)
    start = time.perf_counter()
    status_code = 500
    try:
        try:
            # 8A-2B-12A: limit velikosti těla podle Content-Length (inbox má vlastní, přísnější limit a čte tělo sám).
            declared = request.headers.get("content-length")
            if declared is not None and (not declared.isdigit() or int(declared) > limit_for(request.url.path)):
                response = JSONResponse(status_code=413, content={"detail": TOO_LARGE_DETAIL})
            else:
                response = await call_next(request)
        except Exception:  # noqa: BLE001 — poslední záchytná síť, traceback jen do logu
            logger.exception(
                "unhandled_exception",
                extra={"method": request.method, "path": request.url.path},
            )
            response = JSONResponse(
                status_code=500,
                content={"detail": "Internal Server Error", "request_id": request_id},
            )
        status_code = response.status_code
        duration = time.perf_counter() - start
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time"] = str(round(duration, 4))
        security_headers.apply(request, response)
        if status_code == 403:
            security_headers.note_forbidden(request)
        return response
    finally:
        state = request.state
        logger.info(
            "http_request",
            extra={
                "method": request.method,
                "path": request.url.path,
                "status": status_code,
                "duration_ms": round((time.perf_counter() - start) * 1000, 2),
                "tenant_id": getattr(state, "tenant_id", None),
                "user_id": getattr(state, "user_id", None),
            },
        )
        reset_context(tokens)



def _json_safe(value):
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """
    SEC-PROD-4: stejný tvar jako výchozí FastAPI 422 ({"detail": errors}), jen JSON-bezpečný —
    NaN/Infinity v odmítnutém vstupu (např. cena) dřív shodil serializaci odpovědi na 500.
    """
    return JSONResponse(status_code=422, content={"detail": _json_safe(jsonable_encoder(exc.errors()))})


@app.exception_handler(StoreModeBlocked)
async def store_mode_blocked_handler(request: Request, exc: StoreModeBlocked):
    """8A-2B-11: krok směrem k hardware v prodejně mimo LIVE (příkaz operátora, registrace zařízení) = 409
    se strojovým důvodem `code` (STORE_MODE_SHADOW / STORE_MODE_PAUSED). Transakci vrací `get_db`."""
    return JSONResponse(status_code=409, content={"detail": exc.message, "code": exc.code, "store_mode": exc.mode})


app.include_router(auth.router)
app.include_router(auth_mfa.router)
app.include_router(products.router)
# 8A-2B-9: před stores.router — `/api/stores/summary` nesmí zachytit `/api/stores/{store_id}`.
app.include_router(store_summary.router)
app.include_router(stores.router)
# 8A-2B-11: režim prodejny, porovnání s pokladnou, důkaz ceny na regálu, inbox callbacků.
app.include_router(store_mode_routes.router)
app.include_router(pos_comparison.router)
app.include_router(price_evidence.router)
app.include_router(inbox.router)
app.include_router(esl.router)
app.include_router(audit.router)
app.include_router(integrations.router)
app.include_router(dashboard.router)
app.include_router(locations.router)
app.include_router(users.router)
app.include_router(users.roles_router)
app.include_router(campaigns.router)
app.include_router(ops.health_router)
app.include_router(ops.router)
app.include_router(notifications.router)
# SEC-SIM-1: simulator controls jen v development/test/e2e — v production (i v jakémkoliv
# neznámém prostředí) se router vůbec neregistruje -> 404, žádná inzerovaná debug capability.
app.include_router(provider_connections.router)
app.include_router(gateways.router)
app.include_router(hardware_operations.router)
if simulator_controls_enabled():
    app.include_router(esl_simulator.router)


@app.get("/api/health")
def health():
    return {"status": "ok", "service": settings.APP_NAME, "environment": settings.ENVIRONMENT}
