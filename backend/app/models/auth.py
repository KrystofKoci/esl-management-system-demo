import uuid
import enum

from sqlalchemy import BigInteger, String, Boolean, ForeignKey, Enum, Table, Column, DateTime, Text, UniqueConstraint, text as sql_text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


class RoleName(str, enum.Enum):
    SUPER_ADMIN = "SUPER_ADMIN"
    TENANT_ADMIN = "TENANT_ADMIN"
    STORE_MANAGER = "STORE_MANAGER"
    STORE_OPERATOR = "STORE_OPERATOR"
    READ_ONLY = "READ_ONLY"


# Explicitní permission stringy — granularita nad rámec pouhé role,
# aby šlo v budoucnu měnit oprávnění bez zásahu do kódu.
class PermissionCode(str, enum.Enum):
    PRODUCT_READ = "product:read"
    PRODUCT_WRITE = "product:write"
    PRICE_WRITE = "price:write"
    STORE_WRITE = "store:write"
    ESL_ASSIGN = "esl:assign"
    ESL_UPDATE = "esl:update"
    TEMPLATE_WRITE = "template:write"
    USER_MANAGE = "user:manage"
    AUDIT_READ = "audit:read"
    INTEGRATION_MANAGE = "integration:manage"
    SETTINGS_WRITE = "settings:write"
    # PROMO-3A1: kódy pro campaign API. Zavedeny v PROMO-3A1 (jen definice/mapování rolí);
    # od PROMO-3A5 je vynucuje `app/api/routes/campaigns.py` (read/write/schedule).
    PROMOTION_READ = "promotion:read"
    PROMOTION_WRITE = "promotion:write"
    PROMOTION_SCHEDULE = "promotion:schedule"


role_permissions = Table(
    "role_permissions",
    Base.metadata,
    Column("role_id", UUID(as_uuid=True), ForeignKey("roles.id"), primary_key=True),
    Column("permission_id", UUID(as_uuid=True), ForeignKey("permissions.id"), primary_key=True),
)

user_stores = Table(
    "user_stores",
    Base.metadata,
    Column("user_id", UUID(as_uuid=True), ForeignKey("users.id"), primary_key=True),
    Column("store_id", UUID(as_uuid=True), ForeignKey("stores.id"), primary_key=True),
)


class Permission(UUIDPKMixin, Base):
    __tablename__ = "permissions"

    code: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    description: Mapped[str] = mapped_column(String(255), default="")


class Role(UUIDPKMixin, TenantScopedMixin, Base):
    """
    Role patří tenantovi (mohou být tenant-specifické), ale výchozích 5 rolí
    ze specifikace se seeduje pro každý tenant automaticky.
    """

    __tablename__ = "roles"

    name: Mapped[str] = mapped_column(String(50), nullable=False)
    permissions: Mapped[list["Permission"]] = relationship(secondary=role_permissions)


class User(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "users"
    # RBAC/user management (viz claude/rbac-and-user-management-esl.md): e-mail
    # musí být unikátní v rámci JEDNOHO tenantu (přihlašovací login), ale stejný
    # e-mail smí patřit uživatelům různých tenantů (multi-tenant SaaS). DB
    # constraint místo jen aplikační kontroly, aby se duplicita nedala obejít
    # souběžným requestem (race condition) — viz migrace
    # b7c1e2f3a4d5_users_email_unique_per_tenant.py.
    __table_args__ = (UniqueConstraint("tenant_id", "email", name="uq_users_tenant_id_email"),)

    email: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    hashed_password: Mapped[str] = mapped_column(String(255), nullable=False)
    full_name: Mapped[str] = mapped_column(String(255), default="")
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)

    role_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("roles.id"), nullable=False)
    role: Mapped["Role"] = relationship()

    # STORE_MANAGER / STORE_OPERATOR jsou omezeni na přidělené prodejny (spec bod 5)
    stores: Mapped[list["Store"]] = relationship(secondary=user_stores)

    # SEC-PROD-3 (migrace b9c0d1e2f3a4): admin reset nastaví dočasné heslo + povinnou změnu;
    # dokud je True, API pustí jen /api/auth/me, change-password a logout (app/core/deps.py).
    must_change_password: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    password_changed_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)

    # 8A-2B-12A (migrace e5f6a7b8c9d0): MFA (TOTP). Tajemství je šifrované (secret_box, kontext `mfa:<user_id>`) a
    # nikdy se nevrací přes API po dokončení zápisu. `mfa_pending_secret` = rozpracovaný zápis (ještě nepotvrzený kódem);
    # `mfa_last_step` = poslední přijatý časový krok TOTP — tentýž kód nejde použít dvakrát. Logika: mfa_service.
    mfa_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    mfa_secret: Mapped[str] = mapped_column(Text, nullable=True)
    mfa_pending_secret: Mapped[str] = mapped_column(Text, nullable=True)
    mfa_enrolled_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)
    mfa_last_step: Mapped[int] = mapped_column(BigInteger, nullable=True)

    # 8A-2B-12B (migrace f6a7b8c9d0e2): `deactivated_at` = od kdy je účet neaktivní (lhůta retence účtů);
    # `forgotten_at` = účet byl pseudonymizován (GDPR „zapomenout“) — jméno a e-mail už nejsou osobní údaj.
    deactivated_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)
    forgotten_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)


class MfaBackupCode(UUIDPKMixin, Base):
    """8A-2B-12A: jednorázový záložní kód MFA — jen SHA-256 hash; `used_at` = spotřebovaný (nejde použít znovu)."""
    __tablename__ = "mfa_backup_codes"
    __table_args__ = (UniqueConstraint("user_id", "code_hash", name="uq_mfa_backup_codes_user_hash"),)

    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    code_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=sql_text("now()"))
    used_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)


class RefreshSession(UUIDPKMixin, Base):
    """
    SEC-PROD-3: server-side refresh session = jedna "token family" (jeden login).
    `id` je `sid` claim v refresh i access JWT. Uloženo je jen SHA-256 hash AKTUÁLNÍHO `jti`
    (nikdy raw token ani jti): refresh s jiným jti téže family = reuse starého (rotovaného)
    tokenu -> celá family se revokuje. Řádek se při rotaci zamyká (SELECT ... FOR UPDATE).
    FK ON DELETE CASCADE: session nemá smysl bez uživatele/tenantu.
    """

    __tablename__ = "refresh_sessions"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False, index=True)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    current_jti_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    rotation_count: Mapped[int] = mapped_column(nullable=False, default=0, server_default="0")
    created_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_used_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)
    revocation_reason: Mapped[str] = mapped_column(String(50), nullable=True)
    created_ip: Mapped[str] = mapped_column(String(64), nullable=True)


class APIKey(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "api_keys"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    key_hash: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    key_prefix: Mapped[str] = mapped_column(String(12), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    last_used_at: Mapped[DateTime] = mapped_column(DateTime(timezone=True), nullable=True)
