from sqlalchemy import String, Boolean
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin


class Tenant(UUIDPKMixin, TimestampMixin, Base):
    """
    Zákazník / obchodní řetězec. Systém je multi-tenant od základu —
    'demo' je pouze první instance seedovaná pro vývoj, nikdy hardcoded jinde.
    """

    __tablename__ = "tenants"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(100), unique=True, nullable=False, index=True)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
