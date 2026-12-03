"""
8A-2B-11: POST /api/inbox/{source} — příjem callbacků dodavatelů (durable inbox, viz app/services/inbox_service.py).

Endpoint NEMÁ uživatelskou autentizaci: volajícího ověřuje HMAC podpis tajemstvím provider connection. Tělo se čte
s tvrdým stropem (413 dřív, než se načte celé). Odpovědi: 202 uloženo, 200 duplicita (nic se nezpracuje znovu),
401 neplatný podpis / čas mimo okno / neznámý zdroj (payload se neukládá), 400 podepsaná, ale nečitelná událost.
"""
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.core import rate_limit as rl
from app.core.config import settings
from app.db.session import get_db
from app.services import inbox_service

router = APIRouter(prefix="/api/inbox", tags=["inbox"])


async def _read_limited(request: Request, limit: int) -> bytes | None:
    """Tělo požadavku nejvýš `limit` bajtů; None = překročeno (zbytek se už nečte)."""
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit:
        return None
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


@router.post("/{source}")
async def receive_callback(source: str, request: Request, db: Session = Depends(get_db)):
    # 8A-2B-12A: limit rychlosti na IP — dřív, než se čte tělo nebo ověřuje podpis (levná obrana proti zahlcení).
    ip = request.client.host if request.client else "unknown"
    try:
        budget = await run_in_threadpool(rl.hit, f"rl:inbox:ip:{ip}", settings.INBOX_RATE_LIMIT_IP_MAX, settings.INBOX_RATE_LIMIT_WINDOW_SECONDS)
    except rl.RateLimiterUnavailable:
        budget = rl.Decision(allowed=True)
    if not budget.allowed:
        return JSONResponse(status_code=429, content={"detail": "Příliš mnoho požadavků"}, headers={"Retry-After": str(max(budget.retry_after, 1))})
    body = await _read_limited(request, settings.INBOX_MAX_BODY_BYTES)
    # Práce s DB a zveřejnění do brokeru běží mimo event loop (endpoint je async jen kvůli čtení těla se stropem).
    if body is None:
        await run_in_threadpool(inbox_service.count_rejection, db, inbox_service.UNKNOWN_SOURCE, "TOO_LARGE")
        return JSONResponse(status_code=413, content={"detail": "Požadavek je příliš velký"})
    received = await run_in_threadpool(inbox_service.receive, db, source, request.headers, body)
    if received.event_id is not None:
        # Až PO commitu uložení; selhání brokeru nevadí — řádek zpracuje periodický sweep.
        await run_in_threadpool(inbox_service.publish, received.event_id)
    return JSONResponse(status_code=received.status_code, content=received.body)
