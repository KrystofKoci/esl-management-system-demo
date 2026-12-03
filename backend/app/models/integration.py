import uuid
import enum
from datetime import datetime

from sqlalchemy import String, ForeignKey, DateTime, Enum, Integer
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


class IntegrationType(str, enum.Enum):
    MOCK = "MOCK"
    CSV = "CSV"
    REST = "REST"
    DATABASE = "DATABASE"


class SyncStatusEnum(str, enum.Enum):
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"


class Integration(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    """
    Reprezentuje napojení na ERP/POS zákazníka přes ProductProvider adapter.
    `config` obsahuje connection parametry (cesta k CSV, URL, atd.) — nikdy žádné
    natvrdo zakódované přihlašovací údaje konkrétního zákazníka v kódu.
    """

    __tablename__ = "integrations"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    type: Mapped[IntegrationType] = mapped_column(Enum(IntegrationType), nullable=False)
    config: Mapped[dict] = mapped_column(JSONB, default=dict)
    is_active: Mapped[bool] = mapped_column(default=True)
    max_auto_price_change_percent: Mapped[float] = mapped_column(default=50.0)


class IntegrationSync(UUIDPKMixin, TenantScopedMixin, Base):
    __tablename__ = "integration_syncs"

    integration_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("integrations.id"), nullable=False, index=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ended_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[SyncStatusEnum] = mapped_column(Enum(SyncStatusEnum), default=SyncStatusEnum.RUNNING)

    imported_products: Mapped[int] = mapped_column(Integer, default=0)
    updated_products: Mapped[int] = mapped_column(Integer, default=0)
    created_products: Mapped[int] = mapped_column(Integer, default=0)
    deleted_products: Mapped[int] = mapped_column(Integer, default=0)
    price_changes: Mapped[int] = mapped_column(Integer, default=0)
    errors: Mapped[int] = mapped_column(Integer, default=0)
    error_details: Mapped[dict] = mapped_column(JSONB, default=list)

    # Ceny, které přesáhly max_auto_price_change_percent a čekají na potvrzení (spec bod 25)
    flagged_price_changes: Mapped[dict] = mapped_column(JSONB, default=list)
