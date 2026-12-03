"""8A-2B-10: rendered_artifacts — deduplikované výstupy render pipeline + odkazy z operací a renderů

rendered_artifacts (NOVÁ tabulka, app/models/rendered_artifact.py):
  id UUID PK DEFAULT gen_random_uuid(), tenant_id UUID NOT NULL -> tenants ON DELETE CASCADE
  kind VARCHAR(16) CHECK (CANONICAL | PANEL | WIRE), render_key VARCHAR(64), content_hash VARCHAR(64)
  content_fingerprint VARCHAR(64) NULL (jen CANONICAL: otisk kanonických pixelů = prostor desired_fingerprint)
  format, width, height, palette, size_bytes, encoder_key / encoder_version (jen WIRE; CHECK)
  storage_uri VARCHAR(255) (schéma "db:"), data BYTEA NULL (CHECK: "db:" vyžaduje data)
  render_input JSONB NULL (jen CANONICAL), render_ms DOUBLE PRECISION NULL, created_at, last_referenced_at
Indexy:
  uq_rendered_artifacts_content UNIQUE (tenant_id, kind, content_hash, encoder_key, encoder_version) NULLS NOT DISTINCT
    — deduplikace obsahu UVNITŘ tenantu, cíl ON CONFLICT
  ix_rendered_artifacts_render_key (tenant_id, render_key, kind) — lookup cache
  ix_rendered_artifacts_last_referenced (last_referenced_at) — GC

Existující tabulky (jen nové NULLABLE sloupce bez defaultu = změna katalogu, žádný přepis tabulky, žádný backfill):
  hardware_operations.wire_artifact_id, hardware_operations.canonical_artifact_id -> rendered_artifacts ON DELETE SET NULL
  esl_renders.canonical_artifact_id -> rendered_artifacts ON DELETE SET NULL
  + částečné indexy (WHERE ... IS NOT NULL) pro GC a pro ON DELETE SET NULL.
Staré sloupce (hardware_operations.render_id, esl_renders.image_base64) zůstávají: historické řádky jsou dál
čitelné a operace založené před 2B-10 se odešlou ze svého uloženého renderu. Nové řádky image_base64 neplní.

desired_fingerprint se NEMĚNÍ (stejný vzorec, stejné pixely) — migrace nemění žádný řádek esl_devices
ani hardware_operations, nevzniká žádná operace.

Zámky: CREATE TABLE; ALTER TABLE ADD COLUMN + FK (krátký ACCESS EXCLUSIVE / SHARE ROW EXCLUSIVE na
hardware_operations a esl_renders); CREATE INDEX nad existujícími tabulkami NENÍ CONCURRENTLY (částečné indexy
jsou po migraci prázdné, ale tabulka se jednou přečte — na velké produkční tabulce spustit v údržbovém okně, NF-5).

Downgrade: zruší indexy, sloupce a tabulku. Operace založené po upgradu tím ztratí odkaz na payload
(downgrade je určený pro scratch / DEV rollback před ostrým provozem nové verze).

Revision ID: b1c2d3e4f5a6
Revises: a0b1c2d3e4f5
Create Date: 2026-10-09
"""
from alembic import op

revision = "b1c2d3e4f5a6"
down_revision = "a0b1c2d3e4f5"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
CREATE TABLE rendered_artifacts (
    id UUID NOT NULL DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    kind VARCHAR(16) NOT NULL,
    render_key VARCHAR(64) NOT NULL,
    content_hash VARCHAR(64) NOT NULL,
    content_fingerprint VARCHAR(64),
    format VARCHAR(32) NOT NULL,
    width INTEGER NOT NULL,
    height INTEGER NOT NULL,
    palette VARCHAR(16) NOT NULL,
    size_bytes INTEGER NOT NULL,
    encoder_key VARCHAR(64),
    encoder_version VARCHAR(32),
    storage_uri VARCHAR(255) NOT NULL,
    data BYTEA,
    render_input JSONB,
    render_ms DOUBLE PRECISION,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_referenced_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT rendered_artifacts_pkey PRIMARY KEY (id),
    CONSTRAINT fk_rendered_artifacts_tenant FOREIGN KEY (tenant_id) REFERENCES tenants (id) ON DELETE CASCADE,
    CONSTRAINT ck_rendered_artifacts_kind CHECK (kind IN ('CANONICAL', 'PANEL', 'WIRE')),
    CONSTRAINT ck_rendered_artifacts_encoder_only_wire CHECK (
        (kind = 'WIRE') = (encoder_key IS NOT NULL) AND (encoder_key IS NULL) = (encoder_version IS NULL)),
    CONSTRAINT ck_rendered_artifacts_dimensions CHECK (size_bytes >= 0 AND width > 0 AND height > 0),
    CONSTRAINT ck_rendered_artifacts_db_has_data CHECK (storage_uri NOT LIKE 'db:%' OR data IS NOT NULL)
)
""")
    op.execute(
        "CREATE UNIQUE INDEX uq_rendered_artifacts_content ON rendered_artifacts "
        "(tenant_id, kind, content_hash, encoder_key, encoder_version) NULLS NOT DISTINCT"
    )
    op.execute("CREATE INDEX ix_rendered_artifacts_render_key ON rendered_artifacts (tenant_id, render_key, kind)")
    op.execute("CREATE INDEX ix_rendered_artifacts_last_referenced ON rendered_artifacts (last_referenced_at)")

    op.execute("""
ALTER TABLE hardware_operations
    ADD COLUMN wire_artifact_id UUID,
    ADD COLUMN canonical_artifact_id UUID,
    ADD CONSTRAINT fk_hardware_operations_wire_artifact FOREIGN KEY (wire_artifact_id)
        REFERENCES rendered_artifacts (id) ON DELETE SET NULL,
    ADD CONSTRAINT fk_hardware_operations_canonical_artifact FOREIGN KEY (canonical_artifact_id)
        REFERENCES rendered_artifacts (id) ON DELETE SET NULL
""")
    op.execute(
        "CREATE INDEX ix_hardware_operations_wire_artifact ON hardware_operations (wire_artifact_id) "
        "WHERE wire_artifact_id IS NOT NULL"
    )
    op.execute(
        "CREATE INDEX ix_hardware_operations_canonical_artifact ON hardware_operations (canonical_artifact_id) "
        "WHERE canonical_artifact_id IS NOT NULL"
    )
    op.execute("""
ALTER TABLE esl_renders
    ADD COLUMN canonical_artifact_id UUID,
    ADD CONSTRAINT fk_esl_renders_canonical_artifact FOREIGN KEY (canonical_artifact_id)
        REFERENCES rendered_artifacts (id) ON DELETE SET NULL
""")
    op.execute(
        "CREATE INDEX ix_esl_renders_canonical_artifact ON esl_renders (canonical_artifact_id) "
        "WHERE canonical_artifact_id IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("DROP INDEX ix_esl_renders_canonical_artifact")
    op.execute("ALTER TABLE esl_renders DROP CONSTRAINT fk_esl_renders_canonical_artifact, DROP COLUMN canonical_artifact_id")
    op.execute("DROP INDEX ix_hardware_operations_canonical_artifact")
    op.execute("DROP INDEX ix_hardware_operations_wire_artifact")
    op.execute("""
ALTER TABLE hardware_operations
    DROP CONSTRAINT fk_hardware_operations_canonical_artifact,
    DROP CONSTRAINT fk_hardware_operations_wire_artifact,
    DROP COLUMN canonical_artifact_id,
    DROP COLUMN wire_artifact_id
""")
    op.execute("DROP TABLE rendered_artifacts")
