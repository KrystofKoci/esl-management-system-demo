"""8A-2B-12B: GDPR — zapomenutí uživatele, retence, anonymizace auditu

Revision ID: f6a7b8c9d0e2
Revises: e5f6a7b8c9d0

* users.deactivated_at — od kdy je účet neaktivní (lhůta automatické pseudonymizace); users.forgotten_at — účet byl
  pseudonymizován („zapomenut“). Stávající řádky se nemění (deaktivované účty bez data se samy nikdy nezapomenou).
* Audit je append-only a aplikační DB role na něm v produkci NEMÁ UPDATE. Anonymizaci proto dělají dvě úzké funkce
  SECURITY DEFINER vlastněné vlastníkem schématu — nic jiného než to, co je v nich napsáno, aplikace s auditem neumí:
    esl_audit_anonymize(cutoff, batch)        IP adresa (a e-mail u neúspěšných přihlášení) řádků starších než lhůta
    esl_audit_pseudonymize_user(...)          jméno / e-mail zapomenutého uživatele -> pseudonym; řádky zůstávají
  Řádek auditu se nikdy nemaže a jeho věcný obsah (kdo = ID, co, kdy, výsledek) se nemění.
"""
import sqlalchemy as sa
from alembic import op

revision = "f6a7b8c9d0e2"
down_revision = "e5f6a7b8c9d0"
branch_labels = None
depends_on = None

ANONYMIZE = """
CREATE FUNCTION esl_audit_anonymize(p_cutoff timestamptz, p_batch integer) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
    v_count integer;
BEGIN
    WITH victims AS (
        SELECT id FROM audit_logs
        WHERE "timestamp" < p_cutoff
          AND (ip_address IS NOT NULL OR (jsonb_typeof(details) = 'object' AND details ? 'email'))
        ORDER BY "timestamp"
        LIMIT GREATEST(p_batch, 0)
        FOR UPDATE SKIP LOCKED
    )
    UPDATE audit_logs a
       SET ip_address = NULL,
           details = CASE WHEN jsonb_typeof(a.details) = 'object' AND a.details ? 'email'
                          THEN (a.details - 'email') || jsonb_build_object('email_removed', true)
                          ELSE a.details END
      FROM victims v
     WHERE a.id = v.id;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END
$fn$
"""

PSEUDONYMIZE = """
CREATE FUNCTION esl_audit_pseudonymize_user(p_tenant uuid, p_user uuid, p_pseudonym text, p_email text, p_name text)
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
    v_total integer := 0;
    v_count integer;
BEGIN
    -- 1) řádky, kde uživatel vystupuje jako AKTÉR: snímek jména nahradí pseudonym (ID aktéra zůstává).
    UPDATE audit_logs SET user_display_name = p_pseudonym
     WHERE tenant_id = p_tenant AND user_id = p_user AND user_display_name IS DISTINCT FROM p_pseudonym;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    v_total := v_total + v_count;
    -- 2) řádky O uživateli (vytvoření, změny): e-mail a jméno ve starých / nových hodnotách a detailech.
    UPDATE audit_logs
       SET old_value = CASE WHEN jsonb_typeof(old_value) = 'object' THEN (old_value - 'email' - 'full_name') ELSE old_value END,
           new_value = CASE WHEN jsonb_typeof(new_value) = 'object' THEN (new_value - 'email' - 'full_name') ELSE new_value END,
           details = CASE WHEN jsonb_typeof(details) = 'object' THEN (details - 'email' - 'full_name') ELSE details END
     WHERE tenant_id = p_tenant AND entity_type = 'User' AND entity_id = p_user::text
       AND ((jsonb_typeof(old_value) = 'object' AND old_value ?| ARRAY['email', 'full_name'])
            OR (jsonb_typeof(new_value) = 'object' AND new_value ?| ARRAY['email', 'full_name'])
            OR (jsonb_typeof(details) = 'object' AND details ?| ARRAY['email', 'full_name']));
    GET DIAGNOSTICS v_count = ROW_COUNT;
    v_total := v_total + v_count;
    -- 3) neúspěšná přihlášení a zablokování na jeho e-mail (záměrně bez ID uživatele).
    IF p_email IS NOT NULL AND p_email <> '' THEN
        UPDATE audit_logs
           SET details = (details - 'email') || jsonb_build_object('email_removed', true)
         WHERE tenant_id = p_tenant AND jsonb_typeof(details) = 'object' AND details ->> 'email' = lower(p_email);
        GET DIAGNOSTICS v_count = ROW_COUNT;
        v_total := v_total + v_count;
    END IF;
    RETURN v_total;
END
$fn$
"""


def upgrade() -> None:
    op.add_column("users", sa.Column("deactivated_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("users", sa.Column("forgotten_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index("ix_users_deactivated_at", "users", ["deactivated_at"],
                    postgresql_where=sa.text("deactivated_at IS NOT NULL AND forgotten_at IS NULL"))
    op.create_index("ix_audit_logs_ip_timestamp", "audit_logs", ["timestamp"], postgresql_where=sa.text("ip_address IS NOT NULL"))
    op.execute(ANONYMIZE)
    op.execute(PSEUDONYMIZE)


def downgrade() -> None:
    op.execute("DROP FUNCTION IF EXISTS esl_audit_pseudonymize_user(uuid, uuid, text, text, text)")
    op.execute("DROP FUNCTION IF EXISTS esl_audit_anonymize(timestamptz, integer)")
    op.drop_index("ix_audit_logs_ip_timestamp", table_name="audit_logs")
    op.drop_index("ix_users_deactivated_at", table_name="users")
    op.drop_column("users", "forgotten_at")
    op.drop_column("users", "deactivated_at")
