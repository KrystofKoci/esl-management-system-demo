"""
8A-2B-10: `rendered_artifacts` (master specifikace §30) — deduplikované výstupy render pipeline.

Tři druhy: CANONICAL (RGB render), PANEL (v paletě a orientaci panelu), WIRE (payload výrobce).
Řádek je adresovaný OBSAHEM: unikátní (tenant_id, kind, content_hash, encoder_key, encoder_version).
`render_key` (sha256 kanonického RenderInput) je klíč cache: lookup (tenant_id, kind, render_key) řekne,
že obsah pro daný vstup už existuje, a nic se nerenderuje. Deduplikace je VÝHRADNĚ uvnitř tenantu —
stejný obraz dvou tenantů jsou dva řádky (žádný postranní kanál přes content_hash).

`content_fingerprint` (jen CANONICAL) = otisk kanonických pixelů, tedy prostor `desired_fingerprint`.
`render_input` (jen CANONICAL) = kanonický JSON vstupu: u špatné cenovky jde rozlišit chybu ceny
(špatný vstup) od chyby renderu (správný vstup, špatný obraz).
Binární data jsou zatím v PostgreSQL (`storage_uri` se schématem "db:" + `data`); object storage je
připravený bod rozšíření v ArtifactStore, až ho odůvodní měření.
"""
import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, func, text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, deferred

from app.db.session import Base

ARTIFACT_KINDS = ("CANONICAL", "PANEL", "WIRE")


class RenderedArtifact(Base):
    __tablename__ = "rendered_artifacts"
    __table_args__ = (
        CheckConstraint("kind IN ('CANONICAL', 'PANEL', 'WIRE')", name="ck_rendered_artifacts_kind"),
        CheckConstraint(
            "(kind = 'WIRE') = (encoder_key IS NOT NULL) AND (encoder_key IS NULL) = (encoder_version IS NULL)",
            name="ck_rendered_artifacts_encoder_only_wire",
        ),
        CheckConstraint("size_bytes >= 0 AND width > 0 AND height > 0", name="ck_rendered_artifacts_dimensions"),
        CheckConstraint("storage_uri NOT LIKE 'db:%' OR data IS NOT NULL", name="ck_rendered_artifacts_db_has_data"),
        # Deduplikace obsahu uvnitř tenantu (NULLS NOT DISTINCT: encoder je vyplněný jen u WIRE).
        Index(
            "uq_rendered_artifacts_content", "tenant_id", "kind", "content_hash", "encoder_key", "encoder_version",
            unique=True, postgresql_nulls_not_distinct=True,
        ),
        Index("ix_rendered_artifacts_render_key", "tenant_id", "render_key", "kind"),
        Index("ix_rendered_artifacts_last_referenced", "last_referenced_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"),
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_rendered_artifacts_tenant", ondelete="CASCADE"), nullable=False,
    )
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    render_key: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    format: Mapped[str] = mapped_column(String(32), nullable=False)
    width: Mapped[int] = mapped_column(Integer, nullable=False)
    height: Mapped[int] = mapped_column(Integer, nullable=False)
    palette: Mapped[str] = mapped_column(String(16), nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    encoder_key: Mapped[str | None] = mapped_column(String(64), nullable=True)
    encoder_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    storage_uri: Mapped[str] = mapped_column(String(255), nullable=False)
    # Bajty se nenačítají, dokud o ně kód výslovně nepožádá (seznamy a GC je nepotřebují).
    data: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    render_input: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    render_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    last_referenced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
