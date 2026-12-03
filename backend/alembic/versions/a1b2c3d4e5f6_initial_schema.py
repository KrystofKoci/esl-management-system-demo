"""initial schema

Revision ID: a1b2c3d4e5f6
Revises:
Create Date: 2026-09-03 00:00:00

Ručně vytvořená initial migrace, protože `alembic revision --autogenerate`
vyžaduje živé DB připojení, které v tomto vývojovém prostředí nebylo
k dispozici. Schéma odpovídá aktuálním SQLAlchemy modelům v `app/models/`.

Pravidlo pro `nullable`: SQLAlchemy 2.0 declarative (`Mapped[X]`) bez
explicitního `nullable=` v `mapped_column()` vynucuje NOT NULL, pokud typová
anotace není `X | None`. Žádný model v tomto projektu Optional anotace
nepoužívá — nullable proto vychází buď z explicitního `nullable=True/False`
v modelu, nebo (když chybí) je vždy NOT NULL. Toto pravidlo je zde
dodrženo sloupec po sloupci podle skutečného zdrojového kódu modelů.
"""
import uuid

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "a1b2c3d4e5f6"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # --- tenants ---
    op.create_table(
        "tenants",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("slug", sa.String(100), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("slug", name="uq_tenants_slug"),
    )
    op.create_index("ix_tenants_slug", "tenants", ["slug"])

    # --- permissions (globální, nejsou tenant-scoped, nemají TimestampMixin) ---
    op.create_table(
        "permissions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("code", sa.String(100), nullable=False),
        sa.Column("description", sa.String(255), nullable=False),
        sa.UniqueConstraint("code", name="uq_permissions_code"),
    )

    # --- stores ---
    op.create_table(
        "stores",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("external_id", sa.String(100), nullable=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("address", sa.String(255), nullable=False),
        sa.Column("city", sa.String(120), nullable=False),
        sa.Column("postal_code", sa.String(20), nullable=False),
        sa.Column("gps_lat", sa.Float(), nullable=True),
        sa.Column("gps_lng", sa.Float(), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_stores_tenant_id", "stores", ["tenant_id"])
    op.create_index("ix_stores_external_id", "stores", ["external_id"])

    # --- roles (nemají TimestampMixin) ---
    op.create_table(
        "roles",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("name", sa.String(50), nullable=False),
    )
    op.create_index("ix_roles_tenant_id", "roles", ["tenant_id"])

    # --- role_permissions (M:N asociace) ---
    op.create_table(
        "role_permissions",
        sa.Column("role_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("roles.id"), primary_key=True),
        sa.Column("permission_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("permissions.id"), primary_key=True),
    )

    # --- users ---
    op.create_table(
        "users",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("email", sa.String(255), nullable=False),
        sa.Column("hashed_password", sa.String(255), nullable=False),
        sa.Column("full_name", sa.String(255), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("role_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("roles.id"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_users_tenant_id", "users", ["tenant_id"])
    op.create_index("ix_users_email", "users", ["email"])

    # --- user_stores (M:N asociace) ---
    op.create_table(
        "user_stores",
        sa.Column("user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id"), primary_key=True),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("stores.id"), primary_key=True),
    )

    # --- api_keys ---
    op.create_table(
        "api_keys",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("key_hash", sa.String(255), nullable=False),
        sa.Column("key_prefix", sa.String(12), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("key_hash", name="uq_api_keys_key_hash"),
    )
    op.create_index("ix_api_keys_tenant_id", "api_keys", ["tenant_id"])

    # --- store hierarchie: departments -> aisles -> shelves -> shelf_positions ---
    op.create_table(
        "departments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("stores.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_departments_tenant_id", "departments", ["tenant_id"])

    op.create_table(
        "aisles",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("department_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("departments.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_aisles_tenant_id", "aisles", ["tenant_id"])

    op.create_table(
        "shelves",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("aisle_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("aisles.id"), nullable=False),
        sa.Column("name", sa.String(100), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_shelves_tenant_id", "shelves", ["tenant_id"])

    op.create_table(
        "shelf_positions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("shelf_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("shelves.id"), nullable=False),
        sa.Column("label", sa.String(50), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_shelf_positions_tenant_id", "shelf_positions", ["tenant_id"])

    # --- products ---
    op.create_table(
        "products",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("external_erp_id", sa.String(100), nullable=True),
        sa.Column("ean", sa.String(20), nullable=True),
        sa.Column("sku", sa.String(100), nullable=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("short_name", sa.String(100), nullable=False),
        sa.Column("description", sa.String(2000), nullable=False),
        sa.Column("unit", sa.String(50), nullable=False),
        sa.Column("base_price", sa.Numeric(12, 2), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("unit_price", sa.Numeric(12, 2), nullable=True),
        sa.Column("unit_price_unit", sa.String(20), nullable=True),
        sa.Column("image_url", sa.String(500), nullable=True),
        sa.Column("barcode", sa.String(100), nullable=True),
        sa.Column("qr_data", sa.String(500), nullable=True),
        sa.Column("custom_fields", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_products_tenant_id", "products", ["tenant_id"])
    op.create_index("ix_products_external_erp_id", "products", ["external_erp_id"])
    op.create_index("ix_products_ean", "products", ["ean"])
    op.create_index("ix_products_sku", "products", ["sku"])

    # --- product_prices (tabulka chybějící při hlášené chybě; nemá TimestampMixin) ---
    price_source_enum = postgresql.ENUM(
        "MANUAL", "ERP", "API", "IMPORT", "PROMOTION", "SYSTEM", name="pricesource",
        create_type=False,
    )
    price_source_enum.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "product_prices",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=False),
        sa.Column("old_price", sa.Numeric(12, 2), nullable=True),
        sa.Column("new_price", sa.Numeric(12, 2), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("effective_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("effective_to", sa.DateTime(timezone=True), nullable=True),
        sa.Column("source", price_source_enum, nullable=False),
        sa.Column("changed_by", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id"), nullable=True),
        sa.Column("changed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("is_applied", sa.Boolean(), nullable=False),
    )
    op.create_index("ix_product_prices_tenant_id", "product_prices", ["tenant_id"])
    op.create_index("ix_product_prices_product_id", "product_prices", ["product_id"])

    # --- promotions ---
    op.create_table(
        "promotions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=False),
        sa.Column("promo_price", sa.Numeric(12, 2), nullable=False),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_promotions_tenant_id", "promotions", ["tenant_id"])
    op.create_index("ix_promotions_product_id", "promotions", ["product_id"])

    # --- esl_templates ---
    op.create_table(
        "esl_templates",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("display_width", sa.Integer(), nullable=False),
        sa.Column("display_height", sa.Integer(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_templates_tenant_id", "esl_templates", ["tenant_id"])

    # --- esl_template_versions ---
    op.create_table(
        "esl_template_versions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("template_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_templates.id"), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("elements", postgresql.JSONB(), nullable=False),
        sa.Column("is_published", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_template_versions_tenant_id", "esl_template_versions", ["tenant_id"])
    op.create_index("ix_esl_template_versions_template_id", "esl_template_versions", ["template_id"])

    # --- esl_devices ---
    esl_status_enum = postgresql.ENUM(
        "ONLINE", "OFFLINE", "LOW_BATTERY", "ERROR", "UPDATING", "UNKNOWN", name="eslstatus",
        create_type=False,
    )
    esl_status_enum.create(op.get_bind(), checkfirst=True)
    sync_status_enum = postgresql.ENUM(
        "IN_SYNC", "OUT_OF_SYNC", "UNKNOWN", name="syncstatus",
        create_type=False,
    )
    sync_status_enum.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "esl_devices",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("hardware_id", sa.String(100), nullable=False),
        sa.Column("mac_address", sa.String(50), nullable=True),
        sa.Column("serial_number", sa.String(100), nullable=True),
        sa.Column("manufacturer", sa.String(100), nullable=False),
        sa.Column("model", sa.String(100), nullable=False),
        sa.Column("firmware_version", sa.String(50), nullable=True),
        sa.Column("adapter_type", sa.String(50), nullable=False),
        sa.Column("display_width", sa.Integer(), nullable=True),
        sa.Column("display_height", sa.Integer(), nullable=True),
        sa.Column("display_colors", postgresql.JSONB(), nullable=False),
        sa.Column("capabilities", postgresql.JSONB(), nullable=False),
        sa.Column("battery_percentage", sa.Integer(), nullable=True),
        sa.Column("battery_voltage", sa.Float(), nullable=True),
        sa.Column("signal_strength", sa.Integer(), nullable=True),
        sa.Column("last_seen", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", esl_status_enum, nullable=False),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("stores.id"), nullable=True),
        sa.Column("shelf_position_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("shelf_positions.id"), nullable=True),
        sa.Column("assigned_product_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=True),
        sa.Column("assigned_template_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_templates.id"), nullable=True),
        sa.Column("desired_price", sa.Float(), nullable=True),
        sa.Column("actual_price", sa.Float(), nullable=True),
        sa.Column("sync_status", sync_status_enum, nullable=False),
        sa.Column("last_error", sa.String(500), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("hardware_id", name="uq_esl_devices_hardware_id"),
    )
    op.create_index("ix_esl_devices_tenant_id", "esl_devices", ["tenant_id"])
    op.create_index("ix_esl_devices_hardware_id", "esl_devices", ["hardware_id"])

    # --- esl_assignments ---
    op.create_table(
        "esl_assignments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("esl_device_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_devices.id"), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=False),
        sa.Column("template_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_templates.id"), nullable=True),
        sa.Column("unassigned_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_assignments_tenant_id", "esl_assignments", ["tenant_id"])

    # --- esl_renders ---
    op.create_table(
        "esl_renders",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("esl_device_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_devices.id"), nullable=False),
        sa.Column("template_version_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_template_versions.id"), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=False),
        sa.Column("image_format", sa.String(10), nullable=False),
        sa.Column("image_base64", sa.Text(), nullable=True),
        sa.Column("rendered_data", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_renders_tenant_id", "esl_renders", ["tenant_id"])
    op.create_index("ix_esl_renders_esl_device_id", "esl_renders", ["esl_device_id"])

    # --- esl_update_jobs / esl_update_job_items ---
    job_status_enum = postgresql.ENUM(
        "QUEUED", "PROCESSING", "SUCCESS", "FAILED", "RETRYING", "CANCELLED", name="jobstatus",
        create_type=False,
    )
    job_status_enum.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "esl_update_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("status", job_status_enum, nullable=False),
        sa.Column("requested_by", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id"), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("reason", sa.String(100), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_update_jobs_tenant_id", "esl_update_jobs", ["tenant_id"])

    op.create_table(
        "esl_update_job_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_update_jobs.id"), nullable=False),
        sa.Column("esl_device_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_devices.id"), nullable=False),
        sa.Column("render_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("esl_renders.id"), nullable=True),
        sa.Column("status", job_status_enum, nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.String(500), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_esl_update_job_items_tenant_id", "esl_update_job_items", ["tenant_id"])
    op.create_index("ix_esl_update_job_items_job_id", "esl_update_job_items", ["job_id"])

    # --- integrations / integration_syncs ---
    integration_type_enum = postgresql.ENUM(
        "MOCK", "CSV", "REST", "DATABASE", name="integrationtype",
        create_type=False,
    )
    integration_type_enum.create(op.get_bind(), checkfirst=True)
    sync_status_enum_2 = postgresql.ENUM(
        "RUNNING", "SUCCESS", "FAILED", name="syncstatusenum",
        create_type=False,
    )
    sync_status_enum_2.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "integrations",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("type", integration_type_enum, nullable=False),
        sa.Column("config", postgresql.JSONB(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("max_auto_price_change_percent", sa.Float(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_integrations_tenant_id", "integrations", ["tenant_id"])

    # integration_syncs nemá TimestampMixin
    op.create_table(
        "integration_syncs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("integration_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("integrations.id"), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sync_status_enum_2, nullable=False),
        sa.Column("imported_products", sa.Integer(), nullable=False),
        sa.Column("updated_products", sa.Integer(), nullable=False),
        sa.Column("created_products", sa.Integer(), nullable=False),
        sa.Column("deleted_products", sa.Integer(), nullable=False),
        sa.Column("price_changes", sa.Integer(), nullable=False),
        sa.Column("errors", sa.Integer(), nullable=False),
        sa.Column("error_details", postgresql.JSONB(), nullable=False),
        sa.Column("flagged_price_changes", postgresql.JSONB(), nullable=False),
    )
    op.create_index("ix_integration_syncs_tenant_id", "integration_syncs", ["tenant_id"])
    op.create_index("ix_integration_syncs_integration_id", "integration_syncs", ["integration_id"])

    # --- audit_logs (nemá TimestampMixin, vlastní `timestamp` pole) ---
    audit_action_enum = postgresql.ENUM(
        "LOGIN", "LOGOUT", "PRODUCT_CREATED", "PRODUCT_UPDATED", "PRICE_CHANGED",
        "PROMOTION_CREATED", "ESL_CREATED", "ESL_UPDATED", "ESL_ASSIGNED", "ESL_UNASSIGNED",
        "ESL_UPDATE_REQUESTED", "ESL_UPDATE_SUCCEEDED", "ESL_UPDATE_FAILED",
        "TEMPLATE_CREATED", "TEMPLATE_UPDATED", "STORE_UPDATED", "USER_CREATED", "USER_UPDATED",
        "PERMISSION_CHANGED", "ERP_SYNC_STARTED", "ERP_SYNC_FINISHED", "ERP_SYNC_FAILED",
        "INTEGRATION_CREATED", "INTEGRATION_UPDATED", "API_REQUEST",
        name="auditaction",
        create_type=False,
    )
    audit_action_enum.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "audit_logs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id"), nullable=True),
        sa.Column("user_display_name", sa.String(255), nullable=True),
        sa.Column("action", audit_action_enum, nullable=False),
        sa.Column("entity_type", sa.String(100), nullable=True),
        sa.Column("entity_id", sa.String(100), nullable=True),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("stores.id"), nullable=True),
        sa.Column("old_value", postgresql.JSONB(), nullable=True),
        sa.Column("new_value", postgresql.JSONB(), nullable=True),
        sa.Column("source", sa.String(50), nullable=False),
        sa.Column("ip_address", sa.String(64), nullable=True),
        sa.Column("request_id", sa.String(64), nullable=True),
        sa.Column("success", sa.Boolean(), nullable=False),
        sa.Column("details", postgresql.JSONB(), nullable=True),
    )
    op.create_index("ix_audit_logs_tenant_id", "audit_logs", ["tenant_id"])

    # --- system_events (nemá TimestampMixin, vlastní `timestamp` pole) ---
    op.create_table(
        "system_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("severity", sa.String(20), nullable=False),
        sa.Column("entity_type", sa.String(100), nullable=True),
        sa.Column("entity_id", sa.String(100), nullable=True),
        sa.Column("message", sa.String(500), nullable=False),
        sa.Column("is_resolved", sa.Boolean(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=True),
    )
    op.create_index("ix_system_events_tenant_id", "system_events", ["tenant_id"])


def downgrade() -> None:
    op.drop_table("system_events")
    op.drop_table("audit_logs")
    op.drop_table("integration_syncs")
    op.drop_table("integrations")
    op.drop_table("esl_update_job_items")
    op.drop_table("esl_update_jobs")
    op.drop_table("esl_renders")
    op.drop_table("esl_assignments")
    op.drop_table("esl_devices")
    op.drop_table("esl_template_versions")
    op.drop_table("esl_templates")
    op.drop_table("promotions")
    op.drop_table("product_prices")
    op.drop_table("products")
    op.drop_table("shelf_positions")
    op.drop_table("shelves")
    op.drop_table("aisles")
    op.drop_table("departments")
    op.drop_table("api_keys")
    op.drop_table("user_stores")
    op.drop_table("users")
    op.drop_table("role_permissions")
    op.drop_table("roles")
    op.drop_table("stores")
    op.drop_table("permissions")
    op.drop_table("tenants")

    bind = op.get_bind()
    postgresql.ENUM(name="auditaction").drop(bind, checkfirst=True)
    postgresql.ENUM(name="syncstatusenum").drop(bind, checkfirst=True)
    postgresql.ENUM(name="integrationtype").drop(bind, checkfirst=True)
    postgresql.ENUM(name="jobstatus").drop(bind, checkfirst=True)
    postgresql.ENUM(name="syncstatus").drop(bind, checkfirst=True)
    postgresql.ENUM(name="eslstatus").drop(bind, checkfirst=True)
    postgresql.ENUM(name="pricesource").drop(bind, checkfirst=True)
