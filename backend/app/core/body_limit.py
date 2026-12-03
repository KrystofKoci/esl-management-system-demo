"""
8A-2B-12B: limit velikosti těla požadavku PŘÍMO V APLIKACI — i bez hlavičky Content-Length (chunked přenos).

Kontrola deklarované délky (app/main.py) zachytí poctivého klienta hned; tahle vrstva počítá SKUTEČNĚ přijaté bajty,
takže limit platí i pro tělo posílané po částech nebo s nepravdivou hlavičkou. Reverse proxy má vlastní (přísnější)
limit; aplikace na něj nespoléhá.

Čistý ASGI middleware (obaluje `receive`), přidaný UVNITŘ request_id middleware (blíž k aplikaci). Po překročení `MAX_REQUEST_BODY_BYTES` vyhodí
při čtení těla `HTTPException(413)` — FastAPI ji z čtení těla propouští beze změny, takže klient dostane běžnou JSON
odpověď se všemi hlavičkami a zbytek těla se už nečte. Endpoint, který tělo vůbec nečte, se nezdržuje.
"""
from fastapi import HTTPException

from app.core.config import settings

TOO_LARGE_DETAIL = "Požadavek je příliš velký"

# 8A-SCALE-2F (ADR 8A-SCALE-2F/6): import cen pokladny má vlastní strop — soubor celé sítě (250 000 dvojic ≈ 15 MB) je nad
# obecným limitem. Route sama hlídá skutečný limit tenantu (≤ stropu) z hlavičky i z přijatých bajtů a tělo čte proudem
# až po ověření identity; tady platí jen strop. Stejnou výjimku má proxy (deploy/caddy/Caddyfile).
_OWN_LIMIT_PATHS = {"/api/pos/prices/import": lambda: settings.POS_IMPORT_MAX_BYTES_CEILING}


def limit_for(path: str) -> int:
    """Limit těla požadavku na této cestě (bajty)."""
    own = _OWN_LIMIT_PATHS.get(path)
    return own() if own is not None else settings.MAX_REQUEST_BODY_BYTES


class BodySizeLimitMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        limit, seen = limit_for(scope.get("path", "")), 0

        async def limited_receive():
            nonlocal seen
            message = await receive()
            if message["type"] == "http.request":
                seen += len(message.get("body") or b"")
                if seen > limit:
                    raise HTTPException(status_code=413, detail=TOO_LARGE_DETAIL)
            return message

        await self.app(scope, limited_receive, send)
