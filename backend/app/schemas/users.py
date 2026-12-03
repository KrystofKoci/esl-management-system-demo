from datetime import datetime

from pydantic import BaseModel, EmailStr, Field, field_validator

from app.core.password_policy import validate_password


class RoleOut(BaseModel):
    id: str
    name: str


class UserListOut(BaseModel):
    id: str
    email: str
    full_name: str | None
    is_active: bool
    role: RoleOut
    store_ids: list[str] = []
    created_at: datetime
    mfa_enabled: bool = False        # 8A-2B-12B: stav MFA pro správu uživatelů
    forgotten: bool = False          # 8A-2B-12B: účet byl pseudonymizován (GDPR)


class UserCreate(BaseModel):
    email: EmailStr
    password: str = Field(max_length=1024)
    full_name: str = ""
    role_id: str
    store_ids: list[str] = []

    @field_validator("password")
    @classmethod
    def _password_policy(cls, value: str) -> str:
        # SEC-PROD-3: jednotná policy (min. 12 znaků, max. 72 bajtů UTF-8 kvůli bcrypt).
        return validate_password(value)


class PasswordResetOut(BaseModel):
    """SEC-PROD-3: dočasné heslo se vrací JEDNOU administrátorovi, nikde se neukládá ani neloguje."""
    temporary_password: str
    must_change_password: bool = True
    sessions_revoked: int


class UserUpdate(BaseModel):
    """Všechna pole volitelná — PATCH mění jen to, co je poslané (spec bod B2: jméno, role, aktivní stav).
    E-mail se tímto endpointem záměrně NEMĚNÍ (spec bod B2: "měň pouze pokud to bezpečně podporuje
    současný auth model" — token/refresh flow tohoto projektu vydává JWT vázaný na `sub`=user_id,
    ne na e-mail, takže by to auth model podporoval, ale požadavek na e-mail change je mimo
    minimální scope této fáze a přidal by potřebu ověření nové adresy)."""

    full_name: str | None = None
    role_id: str | None = None
    is_active: bool | None = None
    store_ids: list[str] | None = None


class UserOut(BaseModel):
    id: str
    email: str
    full_name: str | None
    is_active: bool
    role: RoleOut
    store_ids: list[str]
    created_at: datetime
    mfa_enabled: bool = False
    forgotten: bool = False
