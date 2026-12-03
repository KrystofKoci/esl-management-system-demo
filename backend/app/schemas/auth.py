from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    tenant_slug: str
    email: str
    password: str


class RefreshRequest(BaseModel):
    refresh_token: str


class LogoutRequest(BaseModel):
    """SEC-PROD-3: refresh token session, která se má revokovat (volitelný — logout je idempotentní)."""
    refresh_token: str | None = None


class ChangePasswordRequest(BaseModel):
    current_password: str = Field(max_length=1024)
    new_password: str = Field(max_length=1024)


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    # SEC-PROD-3: po admin resetu hesla musí uživatel nejdřív změnit heslo.
    must_change_password: bool = False


class LoginResponse(BaseModel):
    """8A-2B-12A: výsledek kroku "heslo". Buď tokeny (účet bez MFA), nebo mezikrok: `mfa_required` + krátký `mfa_token`
    pro `/api/auth/login/mfa/*`; `mfa_enrollment_required` = správce bez MFA musí nejdřív projít zápisem."""
    access_token: str | None = None
    refresh_token: str | None = None
    must_change_password: bool = False
    mfa_required: bool = False
    mfa_enrollment_required: bool = False
    mfa_token: str | None = None
    backup_codes: list[str] | None = None        # jen odpověď na potvrzení zápisu — zobrazí se jednou


class MfaTokenRequest(BaseModel):
    mfa_token: str = Field(max_length=2048)


class MfaCodeRequest(BaseModel):
    mfa_token: str = Field(max_length=2048)
    code: str = Field(min_length=1, max_length=32)


class MfaCode(BaseModel):
    code: str = Field(min_length=1, max_length=32)


class MfaDisableRequest(BaseModel):
    current_password: str = Field(max_length=1024)
    code: str = Field(min_length=1, max_length=32)


class UserOut(BaseModel):
    id: str
    email: str
    full_name: str | None
    role: str
    # E2E-2: EFEKTIVNÍ permission kódy (stejná sémantika jako require_permission —
    # tenant-wide role mají všechny). Jen UX gating ve frontendu; autoritou zůstává backend.
    permissions: list[str] = []
    must_change_password: bool = False
    # 8A-2B-9B: mód dashboardu z existujícího store scope (NETWORK | AREA | STORE | EMPTY) a počet přiřazených
    # prodejen (None = celý tenant). Jen UX (který pohled a menu ukázat); autoritou zůstává backend.
    dashboard_mode: str = "EMPTY"
    store_count: int | None = None
