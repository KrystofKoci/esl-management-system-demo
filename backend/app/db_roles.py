"""
SEC-PROD-4: PostgreSQL least privilege.

Architektura rolí:
- OWNER / migrační role (POSTGRES_USER z image, případně vlastní owner) — vlastní schéma,
  spouští `alembic upgrade head`, provisioning a zálohy. Používá ji JEN migrate job a backup.
- APLIKAČNÍ role (ESL_DB_APP_USER) — backend, Celery worker a Beat. LOGIN, bez SUPERUSER,
  CREATEDB, CREATEROLE, REPLICATION, BYPASSRLS; jen DML na tabulkách, SELECT na alembic_version,
  audit_logs append-only (bez UPDATE/DELETE/TRUNCATE). Žádné DDL (CREATE ve schématu nemá).

`provision_app_role` je idempotentní (spouští se po každé migraci: nové tabulky dostanou granty
i přes ALTER DEFAULT PRIVILEGES). Heslo se předává jako SQL literal přes psycopg2 (nikdy do logu).
Existující cluster: žádný rebuild — role se jen PŘIDÁ a runtime se přepne na nové credentials.
"""
from __future__ import annotations

from dataclasses import dataclass

FORBIDDEN_ATTRIBUTES = ("rolsuper", "rolcreatedb", "rolcreaterole", "rolbypassrls", "rolreplication")


@dataclass(frozen=True)
class RoleCheck:
    role: str
    flags: dict

    @property
    def problems(self) -> list[str]:
        return [f"DB role aplikace má atribut {name}" for name, value in self.flags.items() if value]


def check_runtime_role(connection) -> RoleCheck:
    """Atributy role, pod kterou běží aktuální spojení (production guard pro API/worker/beat)."""
    from sqlalchemy import text

    row = connection.execute(text(
        "SELECT current_user, rolsuper, rolcreatedb, rolcreaterole, rolbypassrls, rolreplication "
        "FROM pg_roles WHERE rolname = current_user"
    )).first()
    if row is None:
        return RoleCheck(role="?", flags={"unknown_role": True})
    return RoleCheck(role=row[0], flags=dict(zip(FORBIDDEN_ATTRIBUTES, row[1:])))


def provision_app_role(raw_connection, *, app_user: str, app_password: str, database: str, owner: str) -> list[str]:
    """
    Idempotentní CREATE/ALTER role + granty. `raw_connection` = psycopg2 connection jako owner.
    Vrací popis provedených kroků (bez hesla).
    """
    from psycopg2 import sql

    if not app_user or not app_password or app_user == owner:
        raise ValueError("ESL_DB_APP_USER/ESL_DB_APP_PASSWORD chybí nebo je aplikační role shodná s ownerem")
    role = sql.Identifier(app_user)
    steps: list[str] = []
    with raw_connection.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (app_user,))
        exists = cur.fetchone() is not None
        attrs = sql.SQL("LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT PASSWORD {}")
        verb = "ALTER ROLE" if exists else "CREATE ROLE"
        cur.execute(sql.SQL(verb + " {} WITH ").format(role) + attrs.format(sql.Literal(app_password)))
        steps.append(f"{verb} {app_user} (NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS)")

        statements = [
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), role),
            sql.SQL("REVOKE CREATE ON SCHEMA public FROM PUBLIC"),
            sql.SQL("REVOKE CREATE ON SCHEMA public FROM {}").format(role),
            sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role),
            sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {}").format(role),
            sql.SQL("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO {}").format(role),
            sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {}").format(sql.Identifier(owner), role),
            sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                    "GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO {}").format(sql.Identifier(owner), role),
            # audit_logs je append-only; alembic_version jen ke čtení (kontrola schématu při startu).
            sql.SQL("REVOKE UPDATE, DELETE, TRUNCATE ON TABLE audit_logs FROM {}").format(role),
            sql.SQL("REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON TABLE alembic_version FROM {}").format(role),
            sql.SQL("REVOKE TRUNCATE ON ALL TABLES IN SCHEMA public FROM {}").format(role),
        ]
        for statement in statements:
            cur.execute(statement)
        steps.append("granty: CONNECT, USAGE schema, DML na tabulkách, sekvence, default privileges; "
                     "audit_logs append-only, alembic_version read-only, žádné DDL/TRUNCATE")
    raw_connection.commit()
    return steps
