"""
8A-2B-3: systémová topologie simulátoru.

    Tenant -> ESLProviderConnection(SIMULATED) -> Store -> Gateway -> ESLDevice

Simulátor je referenční provider: každé simulované zařízení má connection svého tenantu a — má-li
prodejnu — výchozí simulovanou gateway té prodejny. Topologii zakládá VÝHRADNĚ tento modul
(registrace, seedy); obecné CRUD pro connection/gateway přinese až 2B-4.

VLASTNICTVÍ A IDEMPOTENCE. ID systémových řádků je deterministické (odvozené z ID vlastníka,
stejný vzorec jako v migraci b5c6d7e8f9a0) a jména jsou rezervovaná:
- zakládání je `INSERT ... ON CONFLICT DO NOTHING` — opakovatelné a bezpečné i při souběhu
  (druhá transakce počká na první a nic nevloží); poslední pojistkou je unikátnost v DB,
- systémový řádek jde vždy jednoznačně poznat (deterministické ID + rezervované jméno + značka
  `system_owned`), takže downgrade migrace nikdy nesmaže cizí konfiguraci,
- kolize (rezervované jméno už drží jiný řádek) nic nepřepíše: nevloží se nic a navázání zařízení
  selže na cizím klíči.

Stav poruch simulátoru (offline prodejna/gateway, timeouty, ...) sem NEPATŘÍ — žije v Redis
(app/adapters/esl/simulator.py), PostgreSQL drží jen topologii.
"""
import hashlib
import uuid

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.esl import ESLDevice
from app.models.hardware import ESLProviderConnection, Gateway

SIMULATOR_ADAPTER_KEY = "simulator"
SIMULATED_CONNECTION_MODE = "SIMULATED"
SYSTEM_CONNECTION_NAME = "__system_simulator__"
SYSTEM_GATEWAY_NAME = "__system_simulator_default_gateway__"
SYSTEM_MARKER = {"system_owned": True, "created_by": "simulator_topology"}

_CONNECTION_SEED = "esl-simulator-connection:"
_GATEWAY_SEED = "esl-simulator-gateway:"


def _derived_id(seed: str, owner_id: uuid.UUID) -> uuid.UUID:
    # Shodné s SQL `md5(seed || owner_id::text)::uuid` v migraci.
    return uuid.UUID(hashlib.md5(f"{seed}{owner_id}".encode(), usedforsecurity=False).hexdigest())


def simulator_connection_id(tenant_id: uuid.UUID) -> uuid.UUID:
    return _derived_id(_CONNECTION_SEED, tenant_id)


def simulator_gateway_id(store_id: uuid.UUID) -> uuid.UUID:
    return _derived_id(_GATEWAY_SEED, store_id)


def ensure_simulator_connection(db: Session, tenant_id: uuid.UUID) -> uuid.UUID:
    """Tenant-wide simulátorová connection (store_id NULL). Nekomituje — běží v transakci volajícího."""
    connection_id = simulator_connection_id(tenant_id)
    # db.connection(): bez autoflushe, takže funkce jde volat i z before_flush (tests/conftest.py).
    db.connection().execute(pg_insert(ESLProviderConnection.__table__).values(
        id=connection_id, tenant_id=tenant_id, store_id=None, name=SYSTEM_CONNECTION_NAME,
        adapter_key=SIMULATOR_ADAPTER_KEY, connection_mode=SIMULATED_CONNECTION_MODE,
        config=SYSTEM_MARKER, limits={}, admin_state="ENABLED", circuit_state="CLOSED",
    ).on_conflict_do_nothing())
    return connection_id


def ensure_default_gateway(db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID) -> uuid.UUID:
    """
    Výchozí simulovaná gateway prodejny. ACTIVE = systémem spravovaný, používaný slot; health
    UNKNOWN, protože žádné pozorování neproběhlo (vyhodnocování health je až 2B-8).
    """
    gateway_id = simulator_gateway_id(store_id)
    db.connection().execute(pg_insert(Gateway.__table__).values(
        id=gateway_id, tenant_id=tenant_id, store_id=store_id,
        provider_connection_id=ensure_simulator_connection(db, tenant_id), name=SYSTEM_GATEWAY_NAME,
        kind="LOGICAL_CONTROLLER", lifecycle_status="ACTIVE", health_status="UNKNOWN",
        reported_capabilities={}, attributes=SYSTEM_MARKER, reported_metrics={},
    ).on_conflict_do_nothing())
    return gateway_id


def attach_device(db: Session, device: ESLDevice) -> None:
    """
    Naváže NOVÉ simulované zařízení na systémovou topologii (ve stejné transakci, před commitem):
    connection vždy, gateway jen má-li prodejnu. Zařízení jiného adaptéru ani zařízení s už
    nastavenou connection se nemění. `last_seen_gateway_id` se nenastavuje — je to pozorování.
    """
    if device.adapter_type != SIMULATOR_ADAPTER_KEY or device.provider_connection_id is not None:
        return
    device.provider_connection_id = ensure_simulator_connection(db, device.tenant_id)
    if device.store_id is not None and device.gateway_id is None:
        device.gateway_id = ensure_default_gateway(db, device.tenant_id, device.store_id)


# Hromadné navázání existujících zařízení — stejné kroky jako datová migrace b5c6d7e8f9a0
# (ta má SQL zafixované u sebe). Používají seedy s bulk insertem a testy idempotence.
_BACKFILL_SQL = (
    f"""
    INSERT INTO esl_provider_connections
        (id, tenant_id, store_id, name, adapter_key, connection_mode, config, admin_state, limits, circuit_state)
    SELECT md5('{_CONNECTION_SEED}' || t.tenant_id::text)::uuid, t.tenant_id, NULL, '{SYSTEM_CONNECTION_NAME}',
           '{SIMULATOR_ADAPTER_KEY}', '{SIMULATED_CONNECTION_MODE}', CAST(:marker AS jsonb), 'ENABLED', '{{}}'::jsonb, 'CLOSED'
    FROM (SELECT DISTINCT tenant_id FROM esl_devices WHERE adapter_type = '{SIMULATOR_ADAPTER_KEY}') t
    ON CONFLICT DO NOTHING
    """,
    f"""
    INSERT INTO gateways
        (id, tenant_id, store_id, provider_connection_id, name, kind, lifecycle_status, health_status,
         reported_capabilities, attributes, reported_metrics)
    SELECT md5('{_GATEWAY_SEED}' || s.store_id::text)::uuid, s.tenant_id, s.store_id,
           md5('{_CONNECTION_SEED}' || s.tenant_id::text)::uuid, '{SYSTEM_GATEWAY_NAME}', 'LOGICAL_CONTROLLER',
           'ACTIVE', 'UNKNOWN', '{{}}'::jsonb, CAST(:marker AS jsonb), '{{}}'::jsonb
    FROM (SELECT DISTINCT tenant_id, store_id FROM esl_devices
          WHERE adapter_type = '{SIMULATOR_ADAPTER_KEY}' AND store_id IS NOT NULL) s
    ON CONFLICT DO NOTHING
    """,
    f"""
    UPDATE esl_devices
    SET provider_connection_id = md5('{_CONNECTION_SEED}' || tenant_id::text)::uuid,
        gateway_id = CASE WHEN store_id IS NULL THEN NULL ELSE md5('{_GATEWAY_SEED}' || store_id::text)::uuid END
    WHERE adapter_type = '{SIMULATOR_ADAPTER_KEY}' AND provider_connection_id IS NULL
    """,
)


def backfill_unlinked_simulator_devices(db: Session) -> int:
    """Naváže všechna dosud nenavázaná simulovaná zařízení. Opakovatelné; vrací počet navázaných."""
    import json

    connection, linked = db.connection(), 0
    for statement in _BACKFILL_SQL:
        result = connection.execute(text(statement), {"marker": json.dumps(SYSTEM_MARKER)} if ":marker" in statement else {})
        linked = result.rowcount
    return linked


def is_system_connection(connection: ESLProviderConnection) -> bool:
    """Systémová simulátorová connection (deterministické ID + rezervované jméno + značka)."""
    return (connection.id == simulator_connection_id(connection.tenant_id) and connection.name == SYSTEM_CONNECTION_NAME
            and bool((connection.config or {}).get("system_owned")))


def is_system_gateway(gateway: Gateway) -> bool:
    return (gateway.id == simulator_gateway_id(gateway.store_id) and gateway.name == SYSTEM_GATEWAY_NAME
            and bool((gateway.attributes or {}).get("system_owned")))
