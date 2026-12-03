"""8A-2B-3: systémová topologie simulátoru + navázání existujících simulovaných zařízení

JEN DATA — schéma (tabulky, sloupce, constrainty z a4b5c6d7e8f9) se nemění.

Upgrade:
  1. pro každý tenant se simulovanými zařízeními JEDNA tenant-wide connection
     (adapter_key='simulator', connection_mode='SIMULATED', store_id NULL, bez credentials),
  2. pro každou prodejnu se simulovanými zařízeními JEDNA výchozí simulovaná gateway
     (LOGICAL_CONTROLLER; lifecycle ACTIVE = systémem spravovaný používaný slot, health UNKNOWN =
     žádné pozorování neproběhlo; historie health se nezakládá),
  3. simulovaná zařízení: provider_connection_id vždy, gateway_id jen s prodejnou.
     `last_seen_gateway_id` se NEnastavuje (je to pozorování) a zařízení jiných adaptérů se nemění.

VLASTNICTVÍ. Systémové řádky mají deterministické ID odvozené z vlastníka
(`md5(seed || tenant_id/store_id)::uuid`), rezervované jméno a značku `system_owned` — stejný vzorec
používá runtime (app/hardware/simulator_topology.py). Díky tomu je upgrade opakovatelný
(ON CONFLICT DO NOTHING, navazují se jen nenavázaná zařízení) a downgrade umí přesně poznat, co je
systémové: maže JEN řádky, které splňují ID + jméno + značku.

KONFLIKTY SE NEOPRAVUJÍ. Precheck selže (a nic nezmění), když rezervované jméno/ID už drží jiný
řádek, nebo když je simulované zařízení navázané na jinou connection/gateway, než mu patří.

Downgrade vrátí simulovaná zařízení do nenavázaného stavu a odstraní systémovou topologii (včetně
té, kterou po upgradu založil runtime — je to tatáž systémová topologie). Žádné zařízení se nemaže.
Selže, pokud na systémovou topologii odkazuje cokoliv nečekaného (cizí gateway na systémové
connection, zařízení jiného adaptéru, health historie, last_seen_gateway_id).

Zámky: UPDATE řádkově zamyká dotčená zařízení po dobu jedné transakce; žádné DDL.

Revision ID: b5c6d7e8f9a0
Revises: a4b5c6d7e8f9
Create Date: 2026-10-04
"""
import sqlalchemy as sa
from alembic import op

revision = "b5c6d7e8f9a0"
down_revision = "a4b5c6d7e8f9"
branch_labels = None
depends_on = None

CONNECTION_NAME = "__system_simulator__"
GATEWAY_NAME = "__system_simulator_default_gateway__"
MARKER = '{"system_owned": true, "created_by": "migration:b5c6d7e8f9a0"}'

# SQL výrazy pro deterministická ID (alias tabulky se dosadí).
CONN_ID = "md5('esl-simulator-connection:' || {t}.tenant_id::text)::uuid"
GW_ID = "md5('esl-simulator-gateway:' || {t}.store_id::text)::uuid"

SIM = "adapter_type = 'simulator'"
OWNED_CONNECTION = (
    f"c.id = {CONN_ID.format(t='c')} AND c.name = '{CONNECTION_NAME}' AND c.adapter_key = 'simulator' "
    "AND c.config ->> 'system_owned' = 'true'"
)
OWNED_GATEWAY = (
    f"g.id = {GW_ID.format(t='g')} AND g.name = '{GATEWAY_NAME}' AND g.attributes ->> 'system_owned' = 'true'"
)

UPGRADE_PRECHECKS = (
    ("rezervované jméno/ID simulátorové connection drží nekompatibilní řádek", f"""
        SELECT count(*), min(c.id::text) FROM esl_provider_connections c
        WHERE c.tenant_id IN (SELECT DISTINCT tenant_id FROM esl_devices WHERE {SIM})
          AND (c.name = '{CONNECTION_NAME}' OR c.id = {CONN_ID.format(t='c')})
          AND NOT (c.id = {CONN_ID.format(t='c')} AND c.name = '{CONNECTION_NAME}' AND c.adapter_key = 'simulator'
                   AND c.connection_mode = 'SIMULATED' AND c.store_id IS NULL)
    """),
    ("ID simulátorové connection tenantu drží řádek jiného tenantu", f"""
        SELECT count(*), min(c.id::text) FROM esl_provider_connections c
        JOIN (SELECT DISTINCT tenant_id FROM esl_devices WHERE {SIM}) d ON c.id = {CONN_ID.format(t='d')}
        WHERE c.tenant_id <> d.tenant_id
    """),
    ("simulované zařízení je už navázané na JINOU provider connection", f"""
        SELECT count(*), min(d.id::text) FROM esl_devices d
        WHERE d.{SIM} AND d.provider_connection_id IS NOT NULL AND d.provider_connection_id <> {CONN_ID.format(t='d')}
    """),
    ("simulované zařízení je už navázané na gateway, která není výchozí gateway jeho prodejny", f"""
        SELECT count(*), min(d.id::text) FROM esl_devices d
        WHERE d.{SIM} AND d.gateway_id IS NOT NULL AND (d.store_id IS NULL OR d.gateway_id <> {GW_ID.format(t='d')})
    """),
    ("rezervované jméno/ID výchozí simulované gateway drží nekompatibilní řádek", f"""
        SELECT count(*), min(g.id::text) FROM gateways g
        WHERE g.store_id IN (SELECT DISTINCT store_id FROM esl_devices WHERE {SIM} AND store_id IS NOT NULL)
          AND (g.name = '{GATEWAY_NAME}' OR g.id = {GW_ID.format(t='g')})
          AND NOT (g.id = {GW_ID.format(t='g')} AND g.name = '{GATEWAY_NAME}'
                   AND g.provider_connection_id = {CONN_ID.format(t='g')})
    """),
    ("ID výchozí simulované gateway prodejny drží řádek jiné prodejny", f"""
        SELECT count(*), min(g.id::text) FROM gateways g
        JOIN (SELECT DISTINCT store_id FROM esl_devices WHERE {SIM} AND store_id IS NOT NULL) d ON g.id = {GW_ID.format(t='d')}
        WHERE g.store_id <> d.store_id
    """),
)

DOWNGRADE_PRECHECKS = (
    ("na systémovou connection odkazuje gateway, která není systémová", f"""
        SELECT count(*), min(g.id::text) FROM gateways g
        JOIN esl_provider_connections c ON c.id = g.provider_connection_id
        WHERE {OWNED_CONNECTION} AND NOT ({OWNED_GATEWAY})
    """),
    ("na systémovou connection odkazuje zařízení jiného adaptéru", f"""
        SELECT count(*), min(d.id::text) FROM esl_devices d
        JOIN esl_provider_connections c ON c.id = d.provider_connection_id
        WHERE {OWNED_CONNECTION} AND NOT d.{SIM}
    """),
    ("na systémovou gateway odkazuje zařízení jiného adaptéru", f"""
        SELECT count(*), min(d.id::text) FROM esl_devices d
        JOIN gateways g ON g.id = d.gateway_id
        WHERE {OWNED_GATEWAY} AND NOT d.{SIM}
    """),
    ("na systémovou gateway odkazuje last_seen_gateway_id", f"""
        SELECT count(*), min(d.id::text) FROM esl_devices d
        JOIN gateways g ON g.id = d.last_seen_gateway_id
        WHERE {OWNED_GATEWAY}
    """),
    ("systémová gateway má health historii", f"""
        SELECT count(*), min(h.id::text) FROM gateway_health_transitions h
        JOIN gateways g ON g.id = h.gateway_id
        WHERE {OWNED_GATEWAY}
    """),
)


def _run_prechecks(conn, checks, direction: str) -> None:
    problems = []
    for description, sql in checks:
        count, sample = conn.execute(sa.text(sql)).one()
        if count:
            problems.append(f"{description}: {count} (např. {sample})")
    if problems:
        raise RuntimeError(
            f"8A-2B-3 {direction} precheck: nejednoznačná existující topologie, migrace nic nezměnila. "
            "Konflikty je nutné vyřešit vědomě (po záloze) a spustit znovu. " + "; ".join(problems)
        )


def upgrade() -> None:
    conn = op.get_bind()
    _run_prechecks(conn, UPGRADE_PRECHECKS, "upgrade")

    conn.execute(sa.text(f"""
        INSERT INTO esl_provider_connections
            (id, tenant_id, store_id, name, adapter_key, connection_mode, config, admin_state, limits, circuit_state)
        SELECT {CONN_ID.format(t='t')}, t.tenant_id, NULL, '{CONNECTION_NAME}', 'simulator', 'SIMULATED',
               CAST(:marker AS jsonb), 'ENABLED', '{{}}'::jsonb, 'CLOSED'
        FROM (SELECT DISTINCT tenant_id FROM esl_devices WHERE {SIM}) t
        ON CONFLICT DO NOTHING
    """), {"marker": MARKER})

    conn.execute(sa.text(f"""
        INSERT INTO gateways
            (id, tenant_id, store_id, provider_connection_id, name, kind, lifecycle_status, health_status,
             reported_capabilities, attributes, reported_metrics)
        SELECT {GW_ID.format(t='s')}, s.tenant_id, s.store_id, {CONN_ID.format(t='s')}, '{GATEWAY_NAME}',
               'LOGICAL_CONTROLLER', 'ACTIVE', 'UNKNOWN', '{{}}'::jsonb, CAST(:marker AS jsonb), '{{}}'::jsonb
        FROM (SELECT DISTINCT tenant_id, store_id FROM esl_devices WHERE {SIM} AND store_id IS NOT NULL) s
        ON CONFLICT DO NOTHING
    """), {"marker": MARKER})

    conn.execute(sa.text(f"""
        UPDATE esl_devices d
        SET provider_connection_id = {CONN_ID.format(t='d')},
            gateway_id = CASE WHEN d.store_id IS NULL THEN NULL ELSE {GW_ID.format(t='d')} END
        WHERE d.{SIM} AND d.provider_connection_id IS NULL
    """))

    # Pojistka: po backfillu nesmí zůstat simulované zařízení bez connection nebo s prodejnou bez gateway.
    unlinked = conn.execute(sa.text(f"""
        SELECT count(*) FROM esl_devices d
        WHERE d.{SIM} AND (d.provider_connection_id IS NULL OR (d.store_id IS NOT NULL AND d.gateway_id IS NULL))
    """)).scalar()
    if unlinked:
        raise RuntimeError(f"8A-2B-3 upgrade: {unlinked} simulovaných zařízení zůstalo nenavázaných")


def downgrade() -> None:
    conn = op.get_bind()
    _run_prechecks(conn, DOWNGRADE_PRECHECKS, "downgrade")

    conn.execute(sa.text(f"""
        UPDATE esl_devices d SET gateway_id = NULL
        FROM gateways g WHERE g.id = d.gateway_id AND d.{SIM} AND {OWNED_GATEWAY}
    """))
    conn.execute(sa.text(f"""
        UPDATE esl_devices d SET provider_connection_id = NULL
        FROM esl_provider_connections c WHERE c.id = d.provider_connection_id AND d.{SIM} AND {OWNED_CONNECTION}
    """))
    conn.execute(sa.text(f"DELETE FROM gateways g WHERE {OWNED_GATEWAY}"))
    conn.execute(sa.text(f"DELETE FROM esl_provider_connections c WHERE {OWNED_CONNECTION}"))
