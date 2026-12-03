import uuid

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from sqlalchemy.orm import Session

from app.core.security import decode_token
from app.db.session import get_db
from app.models.auth import User, Role

# HTTPBearer místo OAuth2PasswordBearer: tento backend nikdy neimplementoval
# skutečný OAuth2 password grant (/api/auth/login přijímá vlastní JSON tvar
# {tenant_slug, email, password}, ne standardní form-urlencoded username/password).
# OAuth2PasswordBearer generoval ve Swaggeru "Authorize" formulář, který posílal
# form-urlencoded POST na tokenUrl a dostával 422, protože endpoint čeká JSON.
# HTTPBearer poctivě reprezentuje skutečný mechanismus (holý JWT Bearer token) —
# Swagger Authorize teď jen přijme token k vložení, nezavolá žádný login sám.
# Extrakce "Authorization: Bearer <token>" hlavičky a její chování pro volající
# (frontend i ostatní klienty) zůstává identické.
bearer_scheme = HTTPBearer()

# SEC-PROD-3: jediné endpointy dostupné uživateli s must_change_password (admin reset hesla).
PASSWORD_CHANGE_REQUIRED = "Je nutné změnit heslo"
PASSWORD_CHANGE_ALLOWED_PATHS = frozenset({
    "/api/auth/me", "/api/auth/change-password", "/api/auth/logout", "/api/auth/logout-all",
})


class CurrentUser:
    """Lehký kontejner s uživatelem + resolvovanými permission kódy pro tento request."""

    def __init__(self, user: User, tenant_id: uuid.UUID, permission_codes: set[str]):
        self.user = user
        self.tenant_id = tenant_id
        self.permission_codes = permission_codes
        self.role_name = user.role.name


def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme), db: Session = Depends(get_db),
) -> CurrentUser:
    token = credentials.credentials
    payload = decode_token(token)
    if not payload or payload.get("type") != "access":
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Neplatný nebo expirovaný token")

    user_id = payload.get("sub")
    tenant_id = payload.get("tenant_id")
    user = db.get(User, uuid.UUID(user_id))

    # KRITICKÉ pro tenant isolation: token musí odpovídat aktuálnímu tenant_id uživatele.
    if not user or not user.is_active or str(user.tenant_id) != tenant_id:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Uživatel nenalezen nebo neaktivní")

    # SEC-PROD-3: access token vydaný v rámci session (`sid`) platí jen, dokud session není
    # revokovaná (logout, logout-all, změna/reset hesla, deaktivace, reuse detection).
    # Tokeny bez `sid` vydává jen legacy kód / testy — po nasazení vyprší do ACCESS_TOKEN_EXPIRE_MINUTES.
    if payload.get("sid") is not None:
        from app.services.session_service import access_session_active
        if not access_session_active(db, payload.get("sid"), user):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Neplatný nebo expirovaný token")

    # SEC-PROD-3: po admin resetu hesla smí uživatel jen zjistit svůj stav, změnit heslo a odhlásit se.
    if user.must_change_password and request.url.path not in PASSWORD_CHANGE_ALLOWED_PATHS:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=PASSWORD_CHANGE_REQUIRED)

    # OPS-2: ověřená identita pro request log (app/main.py middleware čte
    # request.state po doběhnutí requestu). Jen IDs, nic z tokenu.
    request.state.tenant_id = str(user.tenant_id)
    request.state.user_id = str(user.id)

    role: Role = user.role
    permission_codes = {p.code for p in role.permissions}
    return CurrentUser(user=user, tenant_id=user.tenant_id, permission_codes=permission_codes)


def require_permission(permission_code: str):
    """
    Použití: `current: CurrentUser = Depends(require_permission(PermissionCode.PRICE_WRITE))`
    SUPER_ADMIN a TENANT_ADMIN procházejí implicitně (viz spec bod 5: TENANT_ADMIN = vše v rámci tenantu).
    """

    def _checker(current: CurrentUser = Depends(get_current_user)) -> CurrentUser:
        if current.role_name in ("SUPER_ADMIN", "TENANT_ADMIN"):
            return current
        if permission_code not in current.permission_codes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Chybí oprávnění: {permission_code}",
            )
        return current

    return _checker


def store_in_scope(store_id: uuid.UUID | None, current: CurrentUser) -> bool:
    """Smí uživatel pracovat s prodejnou `store_id`? Tenant-wide role vždy; ostatní jen s přiřazenými prodejnami."""
    if current.role_name in ("SUPER_ADMIN", "TENANT_ADMIN"):
        return True
    return store_id is not None and store_id in {s.id for s in current.user.stores}


def require_store_access(store_id: uuid.UUID, current: CurrentUser, db: Session, *, not_found: str = "Prodejna nenalezena") -> None:
    """
    8A-2B-12A: prodejna (nebo objekt prodejny) mimo rozsah uživatele se navenek chová PŘESNĚ jako neexistující —
    404 se stejným textem, jaký routa vrací pro neznámé ID (`not_found`; u objektů prodejny ho volající předá).
    Dřívější 403 prozrazovalo, že objekt v jiné prodejně existuje (tests/test_8a2b12a_oracle.py).

    STORE_MANAGER / STORE_OPERATOR / READ_ONLY smí pracovat/číst pouze s
    prodejnami, které mají organizačně přiřazené (spec bod 5).

    ZMĚNA (manuální acceptance test — "READ_ONLY store scope"): READ_ONLY dřív
    patřilo do tenant-wide bypassu spolu se SUPER_ADMIN/TENANT_ADMIN. Scope
    sjednocen s `get_store_scope_ids` níže — READ_ONLY je read-only z hlediska
    OPRÁVNĚNÍ, ale jeho READ scope je teď omezený stejným organizačním store
    assignmentem jako u STORE_MANAGER/STORE_OPERATOR.

    Tuto funkci READ_ONLY v praxi potkává jen na READ endpointech
    (app/api/routes/stores.py::get_store, celý app/api/routes/locations.py,
    oba přes `Depends(get_current_user)` bez permission gate). Na ZÁPISOVÝCH
    endpointech (assign/unassign/update/identify/refresh-status/create_device/
    retry_item) má READ_ONLY vždy PŘED touto kontrolou `require_permission
    (ESL_ASSIGN)`/`(ESL_UPDATE)`, kterou nemá — tam se tedy nikdy nedostane,
    takže žádná write permission se touto změnou nemění.
    """
    if current.role_name in ("SUPER_ADMIN", "TENANT_ADMIN"):
        return
    allowed_ids = {s.id for s in current.user.stores}
    if store_id not in allowed_ids:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=not_found)


def get_store_scope_ids(current: CurrentUser) -> set[uuid.UUID] | None:
    """
    Sdílená store-scope politika pro ČTENÍ/AGREGACI (spec body 6, 10, 13): vrátí
    množinu store_id, na které je `current` READ-omezen, nebo `None` pro
    tenant-wide čtení (SUPER_ADMIN/TENANT_ADMIN).

    ZMĚNA (manuální acceptance test — "READ_ONLY store scope"): READ_ONLY dřív
    patřilo do tenant-wide bypassu — READ_ONLY přiřazený jen k jedné prodejně
    tak viděl ESL/dashboard/audit data VŠECH prodejen tenantu, což neodpovídá
    požadovanému modelu. READ_ONLY je read-only z hlediska OPRÁVNĚNÍ (nemůže
    zapisovat — to se touto změnou nemění), ale jeho READ SCOPE je nově
    omezený stejným organizačním store assignmentem (`User.stores`/store_ids)
    jako u STORE_MANAGER/STORE_OPERATOR. READ_ONLY bez store_ids dostane
    prázdnou množinu (žádná store-scoped data), ne tenant-wide bypass — stejné
    chování, jaké by mělo STORE_MANAGER/STORE_OPERATOR bez přiřazené prodejny.

    JEDNO místo pravdy pro STORE_MANAGER/STORE_OPERATOR/READ_ONLY read-scope,
    aby se politika mezi endpointy, které nad ESL/audit daty agregují nebo
    filtrují (GET /api/esl, /api/dashboard/*, /api/audit — viz jejich moduly),
    nemohla rozejít (dřív duplikováno jako `_READ_TENANT_WIDE_ROLES` přímo v
    app/api/routes/esl.py, což je přesně důvod, proč dashboard tuto politiku
    nikdy nedostal — byla jen lokální pro ten jeden soubor).
    """
    if current.role_name in ("SUPER_ADMIN", "TENANT_ADMIN"):
        return None
    return {s.id for s in current.user.stores}
