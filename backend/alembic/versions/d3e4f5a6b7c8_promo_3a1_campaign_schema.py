"""PROMO-3A1: campaign schema + template roles + tenant-integrity FKs

DB/doménový základ pro manuální, store-scoped kampaně (viz app/models/campaign.py
docstring pro plnou architekturu). Existující `promotions` tabulka/model se v této
migraci NEMĚNÍ — zůstává tenant-wide ERP promo tier (PROMO-1).

Pořadí je záměrné (viz PROMO-3A1 zadání bod 12 — "adding NOT NULL/default/
constraint/index must not fail on existing rows; backfill before enforcing
assumptions"):

  1. composite tenant-integrity UNIQUE(id, tenant_id) na stores/products/esl_templates
     (nutné PŘED FK z nových campaign tabulek, které na tyto dvojice odkazují)
  2. esl_templates.role: ADD COLUMN NOT NULL DEFAULT 'CUSTOM' (bezpečné i s
     existujícími řádky) -> backfill BASIC/PROMO podle jména -> teprve pak CHECK
     a partial unique index (aby nespadly na dosud nezpracovaná data)
  3. nové promotion_campaigns / promotion_campaign_stores / promotion_campaign_items
     tabulky (čerstvé, prázdné — NOT NULL bez server_default je bezpečné)
  4. esl_devices: nový index + nové sloupce (server_default při ADD COLUMN na
     neprázdnou tabulku, pak sundán, aby default zůstal jen na Python/ORM straně
     stejně jako u ostatních boolean sloupců v projektu)

Revision ID: d3e4f5a6b7c8
Revises: b7c1e2f3a4d5
Create Date: 2026-09-22
"""
import uuid

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "d3e4f5a6b7c8"
down_revision = "b7c1e2f3a4d5"
branch_labels = None
depends_on = None


BASIC_TEMPLATE_NAME = "Základní šablona"
PROMO_TEMPLATE_NAME = "Akční šablona"


def upgrade() -> None:
    # --- 1. tenant-integrity composite unique constraints (pro FK z campaign tabulek) ---
    op.create_unique_constraint("uq_stores_id_tenant_id", "stores", ["id", "tenant_id"])
    op.create_unique_constraint("uq_products_id_tenant_id", "products", ["id", "tenant_id"])
    op.create_unique_constraint("uq_esl_templates_id_tenant_id", "esl_templates", ["id", "tenant_id"])

    # --- 2. esl_templates.role: add -> backfill -> enforce ---
    op.add_column("esl_templates", sa.Column("role", sa.String(20), nullable=False, server_default="CUSTOM"))

    # BASIC: nejstarší (created_at ASC, id ASC) řádek jménem "Základní šablona" na
    # tenant se stane kanonickým BASIC; případné další duplicity zůstávají CUSTOM
    # (výchozí hodnota sloupce, žádná akce navíc potřeba).
    op.execute(
        sa.text(
            """
            UPDATE esl_templates t
            SET role = 'BASIC'
            FROM (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY tenant_id ORDER BY created_at ASC, id ASC
                ) AS rn
                FROM esl_templates
                WHERE name = :basic_name
            ) ranked
            WHERE t.id = ranked.id AND ranked.rn = 1
            """
        ).bindparams(basic_name=BASIC_TEMPLATE_NAME)
    )
    # PROMO: všechny řádky jménem "Akční šablona" — vícero PROMO šablon na tenant je povoleno.
    op.execute(
        sa.text("UPDATE esl_templates SET role = 'PROMO' WHERE name = :promo_name")
        .bindparams(promo_name=PROMO_TEMPLATE_NAME)
    )

    # Server default sundán — zbytek projektu drží enum-like defaulty jen na
    # Python/ORM straně (viz TemplateRole.CUSTOM na modelu); nové řádky ho dostanou odsud.
    op.alter_column("esl_templates", "role", server_default=None)

    op.create_check_constraint("ck_esl_templates_role", "esl_templates", "role IN ('BASIC', 'PROMO', 'CUSTOM')")
    # Nejvýš jedna AKTIVNÍ BASIC šablona na tenant. Backfill výše garantuje nejvýš
    # jeden BASIC řádek na tenant, takže tento index při vytváření nikdy nespadne
    # na existující data.
    op.create_index(
        "uq_esl_templates_one_active_basic_per_tenant", "esl_templates", ["tenant_id"],
        unique=True, postgresql_where=sa.text("role = 'BASIC' AND is_active = true"),
    )

    # --- 3. promotion_campaigns ---
    op.create_table(
        "promotion_campaigns",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("background", sa.String(10), nullable=False),
        sa.Column("template_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("display_options", postgresql.JSONB(), nullable=False),
        sa.Column("source", sa.String(20), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("scheduled_by", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancelled_by", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("id", "tenant_id", name="uq_promotion_campaigns_id_tenant_id"),
        sa.CheckConstraint("ends_at > starts_at", name="ck_promotion_campaigns_ends_after_starts"),
        sa.CheckConstraint("status IN ('DRAFT', 'SCHEDULED', 'CANCELLED')", name="ck_promotion_campaigns_status"),
        sa.CheckConstraint("background IN ('WHITE', 'YELLOW', 'RED')", name="ck_promotion_campaigns_background"),
        sa.CheckConstraint("version >= 1", name="ck_promotion_campaigns_version_positive"),
        sa.ForeignKeyConstraint(
            ["template_id", "tenant_id"], ["esl_templates.id", "esl_templates.tenant_id"],
            name="fk_promotion_campaigns_template_tenant",
        ),
    )
    op.create_index("ix_promotion_campaigns_tenant_id", "promotion_campaigns", ["tenant_id"])
    op.create_index(
        "ix_promotion_campaigns_tenant_status_time", "promotion_campaigns",
        ["tenant_id", "status", "starts_at", "ends_at"],
    )

    # --- 3b. promotion_campaign_stores ---
    op.create_table(
        "promotion_campaign_stores",
        sa.Column("campaign_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.ForeignKeyConstraint(
            ["campaign_id", "tenant_id"], ["promotion_campaigns.id", "promotion_campaigns.tenant_id"],
            name="fk_promotion_campaign_stores_campaign_tenant", ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
            name="fk_promotion_campaign_stores_store_tenant",
        ),
    )
    op.create_index("ix_promotion_campaign_stores_tenant_id", "promotion_campaign_stores", ["tenant_id"])
    op.create_index("ix_promotion_campaign_stores_store_id", "promotion_campaign_stores", ["store_id"])

    # --- 3c. promotion_campaign_items ---
    op.create_table(
        "promotion_campaign_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("campaign_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("promo_price", sa.Numeric(12, 2), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("campaign_id", "product_id", name="uq_promotion_campaign_items_campaign_id_product_id"),
        sa.CheckConstraint("promo_price > 0", name="ck_promotion_campaign_items_promo_price_positive"),
        sa.ForeignKeyConstraint(
            ["campaign_id", "tenant_id"], ["promotion_campaigns.id", "promotion_campaigns.tenant_id"],
            name="fk_promotion_campaign_items_campaign_tenant", ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["product_id", "tenant_id"], ["products.id", "products.tenant_id"],
            name="fk_promotion_campaign_items_product_tenant",
        ),
    )
    op.create_index("ix_promotion_campaign_items_tenant_id", "promotion_campaign_items", ["tenant_id"])
    op.create_index("ix_promotion_campaign_items_product_id", "promotion_campaign_items", ["product_id"])

    # --- 4. esl_devices: index + applied_fingerprint/applied_promo ---
    op.create_index("ix_esl_devices_store_id_assigned_product_id", "esl_devices", ["store_id", "assigned_product_id"])

    op.add_column("esl_devices", sa.Column("applied_fingerprint", sa.String(64), nullable=True))
    op.add_column("esl_devices", sa.Column("applied_promo", sa.Boolean(), nullable=False, server_default=sa.false()))
    op.alter_column("esl_devices", "applied_promo", server_default=None)

    op.create_index(
        "ix_esl_devices_applied_promo_true", "esl_devices", ["tenant_id"],
        postgresql_where=sa.text("applied_promo = true"),
    )


def downgrade() -> None:
    op.drop_index("ix_esl_devices_applied_promo_true", table_name="esl_devices")
    op.drop_column("esl_devices", "applied_promo")
    op.drop_column("esl_devices", "applied_fingerprint")
    op.drop_index("ix_esl_devices_store_id_assigned_product_id", table_name="esl_devices")

    op.drop_table("promotion_campaign_items")
    op.drop_table("promotion_campaign_stores")

    op.drop_index("ix_promotion_campaigns_tenant_status_time", table_name="promotion_campaigns")
    op.drop_index("ix_promotion_campaigns_tenant_id", table_name="promotion_campaigns")
    op.drop_table("promotion_campaigns")

    op.drop_index("uq_esl_templates_one_active_basic_per_tenant", table_name="esl_templates")
    op.drop_constraint("ck_esl_templates_role", "esl_templates", type_="check")
    op.drop_column("esl_templates", "role")

    op.drop_constraint("uq_esl_templates_id_tenant_id", "esl_templates", type_="unique")
    op.drop_constraint("uq_products_id_tenant_id", "products", type_="unique")
    op.drop_constraint("uq_stores_id_tenant_id", "stores", type_="unique")
