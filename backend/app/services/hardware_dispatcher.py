"""
8A-2B-7: DISPATCHER hardware operací — jeden ohraničený tick. Politika (priority, rozpočty, férový
výběr, circuit breaker) je v app/hardware/dispatch.py; circuity a vstupní kontrola přímého provedení
v app/services/hardware_circuit_service.py.

    PostgreSQL (trvalé operace)  ->  tick  ->  nejvýš "volná kapacita" zpráv pro executor  ->  adaptér

JEDEN TICK = JEDNA KRÁTKÁ TRANSAKCE + zveřejnění až PO commitu:

    BEGIN
      0  advisory zámek rozpočtů (try — běží-li jiný tick, tento se přeskočí)
      1  propadlé lease (ohraničená dávka, SKIP LOCKED) -> stav, ze kterého lze pokračovat
      2  circuity, které něco omezují: OPEN po termínu -> HALF_OPEN, uvolnění zaseknuté zkoušky
      3  aktivní operace (platný lease) -> využití všech rozpočtů
      4  zavřené circuity: ohraničené uvolnění zaparkovaných operací (dávka, jitter)
      5  HALF_OPEN bez zkoušky: vybrat JEDNU zaparkovanou operaci jako zkoušku
      6  zaparkování splatných operací za otevřeným circuitem (ohraničená dávka)
      7  kandidáti: hlavy řad (skip-scan indexu) -> výběr řad podle priority a rotace prodejen ->
         pár nejdéle čekajících operací každé vybrané řady (ČTENÍ BEZ ZÁMKU, 8A-SCALE-2F)
      7b režimy prodejen mimo LIVE (8A-2B-11; jeden dotaz, jen když jsou kandidáti): odeslání v prodejně mimo
         LIVE se neuvolní a po commitu se zruší (CANCELLED / STORE_MODE_*); ověření za hranicí odeslání projde
      8  férový výběr v Pythonu nad ohraničenou množinou (dispatch.select)
      9  převzetí: lease dispatcheru (token, vlastník, expirace) JEDNÍM příkazem — teprve on řádky zamkne
         (SKIP LOCKED) a znovu ověří, že operace je pořád volná a splatná; kurzor rotace
    COMMIT
    PO COMMITU: zpráva executoru pro každou uvolněnou operaci (ID + token). Selže-li zveřejnění,
    lease se hned vrátí; když nejde ani to, propadne a operaci převezme další tick.

Dispatcher NIKDY nevolá adaptér, nedrží zámky přes zveřejnění do Celery a nečeká na řádkový zámek
operace (všude SKIP LOCKED). Stav operace nemění — jen jí dá lease; co se s ní fyzicky stane, rozhodne
executor (`hardware_operation_service.claim_operation(dispatch_token=...)`).

ZPŮSOBILÉ STAVY (vše ostatní dispatcher nevidí)
    QUEUED                 `next_attempt_at <= now` (nová operace po lhůtě na přímé provedení, operace
                           odložená vstupní kontrolou, propadlý lease před hranicí odeslání)
    RETRY_WAIT             `next_attempt_at <= now` (u RATE_LIMITED = retry_after providera)
    VERIFY_REQUIRED        `next_attempt_at <= now` — další krok je dotaz; čerpá i rozpočet ověřování
    ACCEPTED               `next_attempt_at <= now` — ověření přijatého příkazu (tamtéž)
    WAITING_CONNECTIVITY   jen S termínem a `next_attempt_at <= now`; zaparkovaná (bez termínu) se stane
                           způsobilou až uvolněním po zavření circuitu, nebo jako jeho zkouška
    DISPATCHING/SUBMITTED  jen s PROPADLÝM lease: krok 1 je vrátí do QUEUED / VERIFY_REQUIRED
    CONFIRMED, FAILED, CANCELLED, EXPIRED, SUPERSEDED — nikdy (terminální)

CENA TICKU nezávisí na velikosti fronty ani na počtu prodejen: pevný počet dotazů (žádný dotaz na
prodejnu / connection / gateway), čtení jen hlav řad a ohraničeného počtu kandidátů.
"""
import logging
import math
import os
import socket
import uuid
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Callable

from kombu.exceptions import OperationalError as BrokerUnavailable
from sqlalchemy import bindparam, select, text
from sqlalchemy.dialects.postgresql import ARRAY, TEXT
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Session
from sqlalchemy.types import Boolean, SmallInteger

from app.core.config import settings
from app.hardware.dispatch import (
    BlockReason, Candidate, CircuitPolicy, CircuitScope, CircuitState, CircuitView, Decision, DispatchLimits,
    Priority, Usage, advance, effective_limit, provider_limit_of, ramp_allowance, ramp_step, scope_key,
    select as select_fair,
)
from app.hardware.operations import OperationStatus
from app.models.hardware import ESLProviderConnection, Gateway
from app.models.hardware_dispatch import CIRCUIT_ATTENTION, HardwareCircuit
from app.models.hardware_operation import VERIFY_STEP_SQL, HardwareOperation
from app.services import hardware_circuit_service as circuits
from app.services import hardware_operation_service as hw_ops
from app.services import store_mode_lookup

logger = logging.getLogger(__name__)

_OWNER = f"dispatcher:{socket.gethostname()}:{os.getpid()}"
_UUIDS = ARRAY(PG_UUID(as_uuid=True))
_WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"
_SENDABLE = "('QUEUED', 'RETRY_WAIT', 'WAITING_CONNECTIVITY')"
_LANE = "COALESCE({a}gateway_id, {a}store_id, {a}tenant_id)"
_WAITING_ITEM_MESSAGE = "Čeká na konektivitu: trasa k zařízení je dočasně nedostupná"
_PARK_MESSAGE = "Trasa k zařízení je dočasně odstavená (circuit breaker) — operace čeká na konektivitu"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class TickConfig:
    lease_seconds: int = 60
    recovery_batch: int = 200
    park_batch: int = 500
    jitter_seconds: float = 5.0
    # 8A-SCALE-1F: kolik operací smí prodejna dostat v jednom kole výběru; nejdelší okno, za které se náběh
    # uvolňování po zavření circuitu "dožene" (vynechaný tick nesmí uvolnit víc než tolik sekund práce).
    store_round: int = 2
    ramp_window_seconds: float = 10.0


def tick_config() -> TickConfig:
    return TickConfig(
        lease_seconds=settings.HW_DISPATCH_LEASE_SECONDS, recovery_batch=settings.HW_DISPATCH_RECOVERY_BATCH,
        park_batch=settings.HW_DISPATCH_PARK_BATCH, jitter_seconds=settings.HW_DISPATCH_JITTER_SECONDS,
        store_round=settings.HW_DISPATCH_STORE_ROUND, ramp_window_seconds=2 * float(settings.HW_DISPATCH_TICK_SECONDS),
    )


@dataclass
class TickResult:
    tick_id: str
    refill: bool = False             # 8A-SCALE-1F: doplnění slotů jedné skupiny (ne tick se sweepem)
    skipped: str | None = None
    groups: int = 0                  # skupiny rozpočtu s čekající prací
    lost_attempts: int = 0           # otevřené pokusy mrtvých executorů uzavřené jako LOST_EXECUTOR
    broker_down: bool = False
    active: int = 0                  # aktivní operace na začátku ticku
    recovered: int = 0               # propadlé lease vrácené do způsobilého stavu
    closed: int = 0                  # operace uzavřené po propadlém lease (druh bez ověření)
    reconnect_released: int = 0      # zaparkované operace uvolněné po zavření circuitu
    probes: int = 0                  # zkušební operace vybrané pro HALF_OPEN circuity
    parked: int = 0                  # operace zaparkované za otevřeným circuitem
    lanes: int = 0                   # řady se splatnou prací
    candidates: int = 0              # načtení kandidáti
    released: list = field(default_factory=list)       # [(operation_id, token)]
    decisions: list = field(default_factory=list)      # dispatch.Decision
    blocked: Counter = field(default_factory=Counter)  # důvod -> počet
    published: int = 0
    publish_failed: int = 0
    errors: int = 0
    deadline_expired: list = field(default_factory=list)   # čekající operace po termínu (uzavřou se jako EXPIRED)
    # 8A-2B-11: operace v prodejně mimo LIVE, jejichž dalším krokem by bylo odeslání — [(ID, režim)], zruší se po commitu.
    store_mode_blocked: list = field(default_factory=list)

    def as_dict(self) -> dict:
        """Počítadla pro Celery / periodic_task_runs. Klíče `operations`, `dispatched`, `truncated`
        drží tvar výsledku recovery z 8A-2B-6 (errors > 0 -> ops warning)."""
        return {
            "tick_id": self.tick_id, "skipped": self.skipped, "active": self.active, "recovered": self.recovered,
            "closed": self.closed, "reconnect_released": self.reconnect_released, "probes": self.probes,
            "parked": self.parked, "lanes": self.lanes, "candidates": self.candidates, "expired": len(self.deadline_expired),
            "operations": len(self.released), "dispatched": self.published, "publish_failed": self.publish_failed,
            "blocked": dict(self.blocked), "errors": self.errors, "truncated": False,
            "store_mode_cancelled": len(self.store_mode_blocked),
            "groups": self.groups, "lost_attempts": self.lost_attempts, "refill": self.refill,
        }


# --- SQL -----------------------------------------------------------------------------------------------

def _route_blocked(alias: str) -> str:
    """Operace leží za některým z blokujících rozsahů (:bg gateway, :bp connection, :bs "connection:store")."""
    a = f"{alias}." if alias else ""
    return (
        f"(COALESCE({a}gateway_id = ANY(:bg), false) OR COALESCE({a}provider_connection_id = ANY(:bp), false) "
        f"OR COALESCE(({a}provider_connection_id::text || ':' || {a}store_id::text) = ANY(:bs), false))"
    )


def _blocked_params(statement):
    return statement.bindparams(bindparam("bg", type_=_UUIDS), bindparam("bp", type_=_UUIDS), bindparam("bs", type_=ARRAY(TEXT)))


_op = HardwareOperation.__table__.c
_ACTIVE = (
    select(_op.id, _op.tenant_id, _op.store_id, _op.provider_connection_id, _op.gateway_id, _op.device_id, _op.priority,
           _op.status, _op.kind)
    .where(_op.lease_expires_at.isnot(None), _op.lease_expires_at > bindparam("now"))
)

# 8A-SCALE-1F — FÉROVÝ VÝBĚR: rotace prodejen nad ix_hardware_operations_fair (skupina rozpočtu, prodejna, řada).
# Skupina rozpočtu = provider connection (operace bez ní sdílí skupinu tenantu); prodejna = store (bez ní tenant).
_GROUP = "COALESCE({a}provider_connection_id, {a}tenant_id)"
_FAIR = "COALESCE({a}store_id, {a}tenant_id)"
_DUE = "{a}next_attempt_at IS NOT NULL AND {a}status IN " + _WAITING
_NIL, _MAX = uuid.UUID(int=0), uuid.UUID(int=2 ** 128 - 1)

# Skupiny, které mají čekající práci s termínem: skip-scan přes první sloupec indexu (kroků = počet skupin).
_GROUPS = text(f"""
WITH RECURSIVE g AS (
    (SELECT {_GROUP.format(a="")} AS id FROM hardware_operations WHERE {_DUE.format(a="")}
     ORDER BY {_GROUP.format(a="")} LIMIT 1)
    UNION ALL
    SELECT n.id FROM g CROSS JOIN LATERAL (
        SELECT {_GROUP.format(a="o.")} AS id FROM hardware_operations o
        WHERE {_DUE.format(a="o.")} AND {_GROUP.format(a="o.")} > g.id
        ORDER BY {_GROUP.format(a="o.")} LIMIT 1
    ) n
)
SELECT id FROM g
""")

# Řady (lanes) prodejen skupiny s čekající prací v pořadí rotace prodejen: prodejny z (:after, :upto], pro každou
# všechny její řady (gateway; zařízení bez gateway = řada prodejny). Skip-scan nad (skupina, prodejna, řada) — počet
# kroků je počet VRÁCENÝCH dvojic (≈ volné sloty), ne počet prodejen ani operací ve frontě. Prodejny s plným
# rozpočtem (:skip_stores) a gateway bez volného slotu / za zavřenou trasou (:skip_lanes) se přeskočí už v indexu.
def _lane_step(after: str, upto: str) -> str:
    return (
        f"SELECT {_FAIR.format(a='o.')} AS store, {_LANE.format(a='o.')} AS lane, o.priority FROM hardware_operations o "
        f"WHERE {_DUE.format(a='o.')} AND {_GROUP.format(a='o.')} = :g AND {after} AND {_FAIR.format(a='o.')} <= {upto} "
        f"AND {_FAIR.format(a='o.')} <> ALL(:skip_stores) AND {_LANE.format(a='o.')} <> ALL(:skip_lanes) "
        f"ORDER BY {_FAIR.format(a='o.')}, {_LANE.format(a='o.')}, o.priority LIMIT 1"
    )


def _lane_scan(name: str, after: str, upto: str) -> str:
    # Krok = další trojice (prodejna, řada, priorita) v indexu: přečte se jen to, co ve frontě opravdu je —
    # kandidátní dotaz pak nesonduje priority, které řada nemá.
    triple = f"({_FAIR.format(a='o.')}, {_LANE.format(a='o.')}, o.priority)"
    return f"""{name} AS (
    (SELECT x.store, x.lane, x.priority, 1 AS n FROM ({_lane_step(_FAIR.format(a='o.') + ' > ' + after, upto)}) x)
    UNION ALL
    SELECT x.store, x.lane, x.priority, {name}.n + 1 FROM {name} CROSS JOIN LATERAL (
        {_lane_step(triple + f' > ({name}.store, {name}.lane, {name}.priority)', upto)}
    ) x WHERE {name}.n < :limit
)"""


# Dva úseky rotace JEDNÍM příkazem: "ahead" = prodejny za kurzorem (:after, max], "wrapped" = od začátku po kurzor
# včetně (:low, :after] — čte se jen když "ahead" nenaplnil limit. Bez kurzoru je :after nulové UUID a druhý úsek prázdný.
_LANES = text(f"""
WITH RECURSIVE {_lane_scan("ahead", ":after", ":high")},
{_lane_scan("wrapped", ":low", ":after")}
SELECT 1 AS part, store, lane, priority FROM ahead
UNION ALL
SELECT 2 AS part, store, lane, priority FROM wrapped WHERE (SELECT count(*) FROM ahead) < :limit
ORDER BY part, store, lane, priority
""").bindparams(bindparam("skip_stores", type_=_UUIDS), bindparam("skip_lanes", type_=_UUIDS))

# Kandidáti vybraných řad: nejdéle čekající volné operace, nejvýš :k na trojici (řada, priorita, druh kroku).
# Odeslání a ověření (dotaz) jsou DVĚ podřady téže řady: frontu ověřování s vyčerpaným rozpočtem tak nelze
# "ucpat" hlavu řady a zdržet běžná odeslání. Čte se přes ix_hardware_operations_dispatch (řada, priorita, druh kroku,
# termín) — sonda každé podřady je rozsah indexu, ne průchod celou řadou (8A-SCALE-2F, ADR 8A-SCALE-2F/2).
# 8A-SCALE-2F (ADR 8A-SCALE-2F/3): BEZ ZÁMKU. Dřív `FOR UPDATE SKIP LOCKED` zamykal kandidáty už při čtení a zámky
# se držely přes výběr v Pythonu i přes čekání na zámek rozpočtů — executor převzetí čekal až 2,9 s (SCALE-2 S4/S9).
# Řádky zamyká až `_CLAIM` pod zámkem rozpočtů a operaci, kterou mezitím vzal někdo jiný, nepřevezme.
# Skupina rozpočtu je tu ZÁMĚRNĚ zapsaná rozepsaně (= COALESCE(provider_connection_id, tenant_id)), ne výrazem prvního
# sloupce ix_hardware_operations_fair: jinak planner sáhl po férovém indexu (shoda skupina + řada + priorita), přečetl
# všechny operace řady a seřadil je — přesně to, co má seřazený rozsah ix_hardware_operations_dispatch odstranit.
_CANDIDATES = text(f"""
SELECT c.* FROM unnest(:lanes, :priorities, :verifies) AS p(lane, priority, verify)
CROSS JOIN LATERAL (
    SELECT o.id, o.tenant_id, o.store_id, o.provider_connection_id, o.gateway_id, o.device_id, o.priority,
           o.status, o.kind, o.next_attempt_at, o.created_at
    FROM hardware_operations o
    WHERE {_LANE.format(a="o.")} = p.lane AND o.priority = p.priority
      AND o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= :now AND o.status IN {_WAITING}
      AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= :now)
      AND (o.provider_connection_id = :g OR (o.provider_connection_id IS NULL AND o.tenant_id = :g))
      AND o.device_id <> ALL(:busy_devices)
      AND {VERIFY_STEP_SQL.format(a="o.")} = p.verify
    ORDER BY o.next_attempt_at
    LIMIT :k
) c
""").bindparams(
    bindparam("lanes", type_=_UUIDS), bindparam("priorities", type_=ARRAY(SmallInteger)), bindparam("verifies", type_=ARRAY(Boolean)),
    bindparam("busy_devices", type_=_UUIDS),
)

# Kurzor rotace, vlastní rozpočet a adaptér skupiny JEDNÍM příkazem (skupina bez connection = jen kurzor).
_GROUP_STATE = text("""
SELECT (SELECT store_cursor FROM hardware_dispatch_cursors WHERE group_id = :g) AS cursor,
       c.limits, c.adapter_key
FROM (SELECT 1) one LEFT JOIN esl_provider_connections c ON c.id = :g
""")

_PARK_SET = (
    "status = 'WAITING_CONNECTIVITY', next_attempt_at = NULL, failure_class = 'UNREACHABLE', "
    "failure_code = 'CIRCUIT_OPEN', failure_message = :message, "
    f"priority = CASE WHEN priority = {int(Priority.LIVE_PRICE_CHANGE)} THEN {int(Priority.RECONNECT_CATCHUP)} ELSE priority END, "
    "updated_at = now()"
)
# Dávkové UPDATE s LIMIT (ADR 8A-SCALE-2F/20): výběr je ARRAY(poddotaz) = InitPlan, který proběhne PRÁVĚ JEDNOU, a teprve
# jeho ID se mění. Dřívější `id IN (SELECT … LIMIT :batch FOR UPDATE SKIP LOCKED)` planner smí provést jako Nested Loop
# Semi Join: poddotaz se pak vyhodnocuje pro každý vnější řádek znovu, řádky změněné tímtéž příkazem zámek přeskočí
# a LIMIT vezme další — UPDATE změnil víc řádků, než je dávka (batch 10 -> 18, s vynuceným plánem 2000).
# Zaparkování za otevřený circuit: jen operace, jejichž dalším krokem je ODESLÁNÍ a které nikdo nedrží.
_PARK = _blocked_params(text(f"""
UPDATE hardware_operations SET {_PARK_SET}
WHERE id = ANY(ARRAY(
    SELECT o.id FROM hardware_operations o
    WHERE {_LANE.format(a="o.")} = ANY(:lanes) AND o.next_attempt_at IS NOT NULL AND o.status IN {_SENDABLE}
      AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= :now) AND o.id <> ALL(:probes)
      AND {_route_blocked("o")}
    LIMIT :batch FOR UPDATE SKIP LOCKED
))
RETURNING id
""")).bindparams(bindparam("lanes", type_=_UUIDS), bindparam("probes", type_=_UUIDS))

# 8A-SCALE-2F: kandidáti nejsou zamčení — parkuje se jen to, co nikdo nedrží (zbytek zachytí další tick).
_PARK_IDS = text(f"""
UPDATE hardware_operations SET {_PARK_SET}
WHERE id IN (SELECT id FROM hardware_operations WHERE id = ANY(:ids) AND status IN {_SENDABLE}
             AND (lease_expires_at IS NULL OR lease_expires_at <= now()) FOR UPDATE SKIP LOCKED)
RETURNING id
""").bindparams(bindparam("ids", type_=_UUIDS))

# Deterministický jitter z ID operace (stejná operace -> stejný posun): zlomek <0, 1) * :jitter sekund.
_SQL_JITTER = "(('x' || substr(md5(o2.id::text), 1, 8))::bit(32)::bigint / 4294967296.0) * :jitter"
_PARKED = "o.status = 'WAITING_CONNECTIVITY' AND o.next_attempt_at IS NULL"
_SCOPE_FILTER = {
    CircuitScope.PROVIDER_CONNECTION: "o.provider_connection_id = :provider",
    CircuitScope.STORE: "o.provider_connection_id = :provider AND o.store_id = :store",
    CircuitScope.GATEWAY: "o.provider_connection_id = :provider AND o.store_id = :store AND o.gateway_id = :gateway",
}
# Ohraničené uvolnění po zavření circuitu: nejvýš :batch operací rozsahu na tick, každá s vlastním
# jitterem; operace, které leží ještě za JINÝM blokujícím rozsahem, zůstávají zaparkované. Výběr přes ARRAY(poddotaz)
# jako u _PARK: nejvýš :batch řádků při jakémkoli plánu (ADR 8A-SCALE-2F/20).
_RELEASE = {
    scope: _blocked_params(text(f"""
UPDATE hardware_operations o2 SET next_attempt_at = CAST(:now AS timestamptz) + make_interval(secs => CAST({_SQL_JITTER} AS double precision)),
       updated_at = now()
WHERE o2.id = ANY(ARRAY(
    SELECT o.id FROM hardware_operations o
    WHERE {_PARKED} AND {condition} AND NOT {_route_blocked("o")}
    ORDER BY o.priority, o.created_at LIMIT :batch FOR UPDATE SKIP LOCKED
))
"""))
    for scope, condition in _SCOPE_FILTER.items()
}
_PROBE = {
    scope: _blocked_params(text(f"""
SELECT o.id, o.provider_connection_id, o.store_id, o.gateway_id FROM hardware_operations o
WHERE {_PARKED} AND {condition} AND NOT {_route_blocked("o")}
ORDER BY o.priority, o.created_at LIMIT 1 FOR UPDATE SKIP LOCKED
"""))
    for scope, condition in _SCOPE_FILTER.items()
}
_PROBE_VERIFY = text(f"""
SELECT o.id, o.provider_connection_id, o.store_id, o.gateway_id FROM hardware_operations o
WHERE {_LANE.format(a="o.")} = :lane AND o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= :now
  AND o.status IN ('VERIFY_REQUIRED', 'ACCEPTED') AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= :now)
ORDER BY o.next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED
""")
_PROBE_DUE = text("UPDATE hardware_operations SET next_attempt_at = :due, updated_at = now() WHERE id = :id")

# 8A-SCALE-2F (ADR 8A-SCALE-2F/3): převzetí zamyká až teď — jen řádky, které nikdo nedrží (SKIP LOCKED: převzetí nikdy
# nečeká na executor ani nezdrží executor), a jen operace, které jsou POŘÁD volné a splatné (mezitím je mohl převzít
# executor přímým provedením nebo jiné doplnění). Vrací převzaté ID — uvolní se jen ty. Každé ID je sonda primárního
# klíče (LATERAL, v pořadí ID): spojení s polem jako celkem planner podle zastaralé statistiky vedl přes
# ix_hardware_operations_due = přes všechny splatné operace (v S1 statisíce).
_CLAIM = text(f"""
WITH v AS (SELECT * FROM unnest(:ids, :tokens) AS v(id, token)),
free AS (
    SELECT f.id FROM (SELECT id FROM v ORDER BY id) w CROSS JOIN LATERAL (
        SELECT o.id FROM hardware_operations o
        WHERE o.id = w.id
          -- Nové ověření je v CASE záměrně: jedinou indexovatelnou podmínkou je klíč. S podmínkou termínu planner podle
          -- statistiky (odhad „skoro nic není splatné“) volil ix_hardware_operations_dispatch a každá sonda procházela
          -- všechny splatné operace s filtrem na ID (vývojový běh 2F, S9: převzetí 1–2 s pod zámkem rozpočtů).
          AND CASE WHEN o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= :now AND o.status IN {_WAITING}
                        AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= :now) THEN true ELSE false END
        FOR UPDATE OF o SKIP LOCKED
    ) f
)
UPDATE hardware_operations o SET lease_token = v.token, lease_owner = :owner, lease_expires_at = :expires, updated_at = now()
FROM v JOIN free ON free.id = v.id
WHERE o.id = v.id
RETURNING o.id
""").bindparams(bindparam("ids", type_=_UUIDS), bindparam("tokens", type_=_UUIDS))

_UNCLAIM = text("""
UPDATE hardware_operations SET lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL,
       next_attempt_at = :retry_at, updated_at = now()
WHERE id = :id AND lease_token = :token
""")

_DEADLINE_DUE = text("""
SELECT id FROM hardware_operations
WHERE deadline_at IS NOT NULL AND deadline_at <= :now AND status IN ('QUEUED', 'RETRY_WAIT', 'WAITING_CONNECTIVITY')
  AND (lease_expires_at IS NULL OR lease_expires_at <= :now)
ORDER BY deadline_at LIMIT :batch
""")

# 8A-2B-8: položka update jobu nesmí po dobu výpadku viset v PROCESSING — dostane viditelný stav "čeká na konektivitu".
_PARKED_ITEMS = text("""
UPDATE esl_update_job_items SET status = 'RETRYING', last_error = :message, next_retry_at = :hold
WHERE hardware_operation_id = ANY(:ids) AND status = 'PROCESSING'
""").bindparams(bindparam("ids", type_=_UUIDS))

_CURSOR_WRITE = text("""
INSERT INTO hardware_dispatch_cursors (group_id, store_cursor, updated_at) VALUES (:g, :cursor, :now)
ON CONFLICT (group_id) DO UPDATE SET store_cursor = EXCLUDED.store_cursor, updated_at = EXCLUDED.updated_at
""")
_TICK_STAMP = text("""
INSERT INTO hardware_dispatcher_state (id, last_tick_at) VALUES (1, :now)
ON CONFLICT (id) DO UPDATE SET last_tick_at = EXCLUDED.last_tick_at
""")

# 8A-SCALE-1F (ADR 8A-SCALE-1F/6): otevřený pokus executoru, kterému vypršelo převzetí, se uzavře jako LOST_EXECUTOR.
# Výsledek se zapisuje právě jednou (finished_at IS NULL) — opožděný výsledek téhož executoru už pokus nepřepíše.
_LOST_MESSAGE = "Executor nezapsal výsledek kroku do vypršení převzetí (pád procesu / ztracené spojení)"
_CLOSE_LOST_ATTEMPTS = text("""
UPDATE hardware_operation_attempts SET finished_at = :now, error_code = 'LOST_EXECUTOR', safe_message = :message,
       failure_class = CASE WHEN send_boundary_at IS NOT NULL THEN 'UNKNOWN_OUTCOME' END
WHERE operation_id = ANY(:ids) AND finished_at IS NULL
""").bindparams(bindparam("ids", type_=_UUIDS))
# Pojistka invariantu "žádný pokus otevřený déle než převzetí + rezerva": pokus, jehož lease už operace nedrží
# (převzal ji někdo jiný, nebo je uzavřená). Částečný index nad otevřenými pokusy — historie se nečte.
_CLOSE_ORPHAN_ATTEMPTS = text("""
UPDATE hardware_operation_attempts a SET finished_at = :now, error_code = 'LOST_EXECUTOR', safe_message = :message,
       failure_class = CASE WHEN a.send_boundary_at IS NOT NULL THEN 'UNKNOWN_OUTCOME' END
WHERE a.finished_at IS NULL AND a.started_at < :cutoff
  AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE o.id = a.operation_id AND o.lease_token = a.lease_token
                  AND o.lease_expires_at > :now)
RETURNING a.operation_id
""")


# --- kroky ticku ---------------------------------------------------------------------------------------

def _recover_expired_leases(db: Session, now: datetime, batch: int) -> tuple[int, list, int]:
    """Krok 1. Vrací (počet vrácených operací, [(ID, terminální přechod)] k uzavření PO commitu, počet pokusů
    uzavřených jako LOST_EXECUTOR). 8A-SCALE-1F: pokus, který mrtvý executor nechal otevřený, se uzavře TADY —
    týmž krokem, který jeho operaci vrací do fronty / k ověření; druhým příkazem jen když něco propadlo."""
    op = HardwareOperation
    rows = (
        db.query(op).filter(op.lease_expires_at.isnot(None), op.lease_expires_at <= now)
        .order_by(op.lease_expires_at).limit(batch).populate_existing().with_for_update(skip_locked=True).all()
    )
    recovered, to_close = 0, []
    if rows:
        # 8A-SCALE-1G (ADR 8A-SCALE-1G/15): které převzetí propadlo a čí bylo (dispatcher = zpráva executor nezačal).
        logger.warning("hardware_dispatch_leases_expired", extra={"operations": [
            {"id": str(row.id), "status": row.status, "owner": (row.lease_owner or "")[:64],
             "expired_at": row.lease_expires_at.isoformat() if row.lease_expires_at else None} for row in rows[:20]],
            "count": len(rows)})
    for operation in rows:
        if operation.status in hw_ops.TERMINAL_STATUSES:
            hw_ops._clear_lease(operation)
            continue
        terminal = hw_ops.normalize_expired_lease(operation, now)
        if terminal is not None:
            to_close.append((operation.id, terminal))
            continue
        if operation.status == OperationStatus.QUEUED.value and (
                operation.next_attempt_at is None or operation.next_attempt_at > now):
            operation.next_attempt_at = now
        recovered += 1
    db.flush()
    lost = 0
    if rows:
        lost = db.execute(_CLOSE_LOST_ATTEMPTS, {"ids": [row.id for row in rows], "now": now, "message": _LOST_MESSAGE}).rowcount
        if lost:
            logger.warning("hardware_attempt_lost_executor", extra={"attempts": lost, "reason": "lease_expired"})
    return recovered, to_close, lost


def _close_orphan_attempts(db: Session, now: datetime) -> int:
    """Pojistka invariantu: žádný pokus není otevřený déle než převzetí executoru + rezerva. Jeden příkaz na sweep."""
    cutoff = now - timedelta(seconds=hw_ops.LEASE_SECONDS + settings.HW_ATTEMPT_ORPHAN_GRACE_SECONDS)
    closed = db.execute(_CLOSE_ORPHAN_ATTEMPTS, {"now": now, "cutoff": cutoff, "message": _LOST_MESSAGE}).rowcount
    if closed:
        logger.warning("hardware_attempt_lost_executor", extra={"attempts": closed, "reason": "orphan_sweep"})
    return closed


class _Blocking:
    """Rozsahy, přes které se teď nesmí nic poslat — jako pole pro SQL i množiny pro výběr řad."""

    def __init__(self, rows: list[HardwareCircuit], *, include_probing: bool):
        self.gateways, self.providers, self.stores = set(), set(), set()
        self.rows = []
        for circuit in rows:
            if circuit.state == CircuitState.CLOSED.value:
                continue
            if (circuit.state == CircuitState.HALF_OPEN.value and circuit.probe_operation_id is not None
                    and not include_probing):
                continue
            self.rows.append(circuit)
            if circuit.scope_type == CircuitScope.GATEWAY.value:
                self.gateways.add(circuit.gateway_id)
            elif circuit.scope_type == CircuitScope.STORE.value:
                self.stores.add((circuit.provider_connection_id, circuit.store_id))
            else:
                self.providers.add(circuit.provider_connection_id)

    def __bool__(self) -> bool:
        return bool(self.rows)

    def params(self, *, without: HardwareCircuit | None = None) -> dict:
        gateways, providers, stores = set(self.gateways), set(self.providers), set(self.stores)
        if without is not None:
            gateways.discard(without.gateway_id)
            if without.scope_type == CircuitScope.STORE.value:
                stores.discard((without.provider_connection_id, without.store_id))
            elif without.scope_type == CircuitScope.PROVIDER_CONNECTION.value:
                providers.discard(without.provider_connection_id)
        return {"bg": list(gateways), "bp": list(providers), "bs": [f"{provider}:{store}" for provider, store in stores]}

    def covers(self, provider_connection_id, store_id, gateway_id) -> bool:
        return (gateway_id in self.gateways or provider_connection_id in self.providers
                or (provider_connection_id, store_id) in self.stores)


def _scope_params(circuit: HardwareCircuit) -> dict:
    return {"provider": circuit.provider_connection_id, "store": circuit.store_id, "gateway": circuit.gateway_id}


def _scope_ceiling(circuit: HardwareCircuit, limits: DispatchLimits) -> float:
    """Strop rychlosti náběhu = rozpočet rozsahu (víc operací za sekundu, než kolik jich smí běžet, nemá smysl)."""
    if circuit.scope_type == CircuitScope.GATEWAY.value:
        return float(limits.gateway_limit)
    if circuit.scope_type == CircuitScope.STORE.value:
        return float(limits.store_limit)
    return float(limits.provider(circuit.provider_connection_id))


def _release_after_close(db: Session, rows: list[HardwareCircuit], blocking: _Blocking, now: datetime, config: TickConfig,
                         policy: CircuitPolicy | None = None, limits: DispatchLimits | None = None) -> int:
    """Krok 4 (8A-SCALE-1F, ADR 8A-SCALE-1F/4). Žádné "všech 20 000 naráz" a žádných pevných 10/s: rozsah uvolňuje
    zaparkované operace rychlostí NÁBĚHU (`ramp_rate`) — začíná na startovní hodnotě, každý krok bez chyb ji
    zdvojnásobí až po rozpočet rozsahu, chybovost nad prahem ji sníží na polovinu. Každá operace dostane vlastní
    jitter; kolik se jich pak skutečně odešle, dál řídí rozpočty a náběh rozpočtu rozsahu (`ramp_until`)."""
    policy = policy or circuits.circuit_policy()
    limits = limits or circuits.dispatch_limits()
    released = 0
    for circuit in rows:
        if not circuit.release_pending or circuit.state != CircuitState.CLOSED.value:
            continue
        if circuit.ramp_rate is None:   # řádek z doby před 1F (release_pending bez náběhu): náběh začíná teď
            circuit.ramp_rate, circuit.ramp_step_at, circuit.ramp_released_at = policy.ramp_start_per_second, now, None
            circuit.ramp_released = circuit.ramp_failures = 0
        ramp_step(circuit, policy, now, ceiling=_scope_ceiling(circuit, limits))
        allowance = ramp_allowance(circuit, now, max_window_seconds=config.ramp_window_seconds)
        if allowance <= 0:
            continue
        count = db.execute(_RELEASE[CircuitScope(circuit.scope_type)], {
            **_scope_params(circuit), **blocking.params(), "now": now, "batch": allowance,
            "jitter": config.jitter_seconds,
        }).rowcount
        released += count
        circuit.ramp_released = (circuit.ramp_released or 0) + count
        circuit.ramp_released_at = now
        if count < allowance:
            circuit.release_pending = False
            circuit.ramp_rate = circuit.ramp_step_at = circuit.ramp_released_at = None
            circuit.ramp_released = circuit.ramp_failures = 0
    return released


def _choose_probes(db: Session, rows: list[HardwareCircuit], now: datetime, policy: CircuitPolicy) -> int:
    """Krok 5. HALF_OPEN circuit bez zkoušky dostane nejvýš `probe_count` (= 1) zaparkovanou operaci:
    ta jediná smí přes rozsah projít. Bere se od nejužšího rozsahu; operace, která leží za jiným
    blokujícím rozsahem, zkouškou být nemůže. Stejná operace poslouží všem HALF_OPEN rozsahům své trasy."""
    order = {CircuitScope.GATEWAY.value: 0, CircuitScope.STORE.value: 1, CircuitScope.PROVIDER_CONNECTION.value: 2}
    chosen = 0
    # 8A-2B-8: zkoušku REÁLNOU operací nedostane (a) circuit otevřený odmítnutím přihlašovacích údajů — ten zkouší
    # read-only health service, (b) gateway, kterou health stále vidí OFFLINE: nic se neuvolní před stabilizací.
    waiting = [c.gateway_id for c in rows if c.state == CircuitState.HALF_OPEN.value and c.probe_operation_id is None
               and c.gateway_id is not None and not c.probe_readonly]
    offline = set(db.execute(select(Gateway.id).where(Gateway.id.in_(waiting), Gateway.health_status == "OFFLINE")).scalars()) if waiting else set()
    for circuit in sorted(rows, key=lambda c: (order[c.scope_type], c.scope_key)):
        if (circuit.state != CircuitState.HALF_OPEN.value or circuit.probe_operation_id is not None
                or circuit.probe_readonly or circuit.gateway_id in offline):
            continue
        # Blokuje vše OPEN a HALF_OPEN se zkouškou; HALF_OPEN bez zkoušky (tento i ostatní) ne.
        blocking = _Blocking([c for c in rows if c.state == CircuitState.OPEN.value or c.probe_operation_id is not None],
                             include_probing=True)
        # 8A-2B-8: zkouškou je přednostně OVĚŘENÍ (read-only dotaz čekající za gateway), až potom zaparkované odeslání.
        probe = db.execute(_PROBE_VERIFY, {"lane": circuit.gateway_id, "now": now}).first() if circuit.gateway_id else None
        verify_probe = probe is not None
        if probe is None:
            probe = db.execute(_PROBE[CircuitScope(circuit.scope_type)], {**_scope_params(circuit), **blocking.params()}).first()
        if probe is None:
            continue
        if not verify_probe:
            db.execute(_PROBE_DUE, {"id": probe.id, "due": circuit.opened_at or now})
        expires = now + timedelta(seconds=policy.probe_timeout_seconds)
        keys = {scope_key(scope, probe.provider_connection_id, probe.store_id, probe.gateway_id) for scope in CircuitScope}
        for other in rows:
            if (other.state == CircuitState.HALF_OPEN.value and other.probe_operation_id is None
                    and other.scope_key in keys):
                other.probe_operation_id, other.probe_expires_at = probe.id, expires
        chosen += 1
    return chosen


def _park_blocked(db: Session, blocking: _Blocking, probes: list, now: datetime, batch: int) -> int:
    """Krok 6. Řady (lanes) blokovaných rozsahů: gateway přímo; u prodejny a connection jejich gateway
    + řada prodejny / tenantu pro zařízení bez gateway. Jeden dotaz na gateway, jeden UPDATE."""
    if not blocking:
        return 0
    lanes = set(blocking.gateways)
    if blocking.providers or blocking.stores:
        providers = list(blocking.providers | {provider for provider, _store in blocking.stores})
        for gateway_id, provider_id, store_id in db.execute(
                select(Gateway.id, Gateway.provider_connection_id, Gateway.store_id)
                .where(Gateway.provider_connection_id.in_(providers))):
            if provider_id in blocking.providers or (provider_id, store_id) in blocking.stores:
                lanes.update((gateway_id, store_id))
        lanes.update(store for _provider, store in blocking.stores)
        lanes.update(circuit.tenant_id for circuit in blocking.rows if circuit.scope_type == CircuitScope.PROVIDER_CONNECTION.value)
    parked = [row[0] for row in db.execute(_PARK, {
        **blocking.params(), "lanes": list(lanes), "probes": probes, "now": now, "batch": batch, "message": _PARK_MESSAGE,
    })]
    _show_waiting_items(db, parked, now)
    return len(parked)


def _show_waiting_items(db: Session, operation_ids: list, now: datetime) -> None:
    """Položky update jobů zaparkovaných operací: PROCESSING -> RETRYING s textem "čeká na konektivitu" (jeden
    UPDATE jen když se něco zaparkovalo). Položku dál vlastní operace — sweeper ani retry položky ji nebudí."""
    if operation_ids:
        db.execute(_PARKED_ITEMS, {"ids": operation_ids, "message": _WAITING_ITEM_MESSAGE, "hold": now + timedelta(hours=24)})


def _provider_overrides(db: Session, provider_ids: set) -> dict:
    provider_ids.discard(None)
    if not provider_ids:
        return {}
    connection = ESLProviderConnection
    rows = db.execute(select(connection.id, connection.limits).where(connection.id.in_(provider_ids)))
    return {row.id: limit for row in rows if (limit := provider_limit_of(row.limits)) is not None}


def _log_decision(decision: Decision, tick_id: str, *, parked: bool = False) -> None:
    item, block = decision.candidate, decision.block
    extra = {
        "operation_id": str(item.id), "tenant_id": str(item.tenant_id),
        "store_id": str(item.store_id) if item.store_id else None,
        "provider_connection_id": str(item.provider_connection_id) if item.provider_connection_id else None,
        "gateway_id": str(item.gateway_id) if item.gateway_id else None, "device_id": str(item.device_id),
        "operation_kind": item.kind, "operation_status": item.status, "priority": item.priority,
        "effective_priority": decision.effective_priority,
        "decision": "RELEASED" if decision.released else ("PARKED" if parked else "BLOCKED"),
        "blocked_reason": block.reason.value if block else None, "budget_scope": block.scope if block else None,
        "circuit_state": block.circuit_state if block else None,
        "retry_at": item.next_attempt_at.isoformat() if item.next_attempt_at else None, "correlation_id": tick_id,
    }
    # Uvolnění a zaparkování mění stav světa -> INFO; opakované "teď ne" (rozpočet) jen DEBUG + souhrn ticku.
    logger.log(logging.INFO if decision.released or parked else logging.DEBUG, "hardware_dispatch_decision", extra=extra)


# --- tick, doplnění a výběr skupiny --------------------------------------------------------------------

_LANE_MARGIN = 8           # řady navíc proti volným slotům (řada, kterou v tomto výběru nepustí rozpočet)
_LANES_PER_STORE = 3       # odhad řad na prodejnu pro velikost čtení (jen velikost dávky, na správnost nemá vliv)
_LANE_PASSES = 3           # kolikrát smí výběr dočíst další prodejny, když přečtené neměly splatnou práci


def dispatch_tick(
    db: Session, release: Callable[[uuid.UUID, uuid.UUID], None], *, now: datetime | None = None,
    limits: DispatchLimits | None = None, policy: CircuitPolicy | None = None, config: TickConfig | None = None,
    owner: str | None = None,
) -> TickResult:
    """
    Jeden ohraničený tick (viz hlavička modulu): SWEEP (vlastní krátká transakce) a potom férový výběr pro každou
    skupinu rozpočtu, která má čekající práci (`_dispatch_group` — stejný výběr dělá doplnění `refill`).
    `release(operation_id, token)` se volá až PO commitu převzetí: v produkci pošle zprávu executoru, v režimu
    `inline` operaci rovnou provede. Uvolní se nejvýš tolik operací, kolik je volné kapacity.

    `limits` bez `provider_overrides` si vlastní rozpočty connection dočte z jejich `limits`.
    Volající předává session BEZ rozpracované práce.
    """
    now = now or _utcnow()
    policy = policy or circuits.circuit_policy()
    config = config or tick_config()
    result = TickResult(tick_id=uuid.uuid4().hex)
    hw_ops._end_transaction(db)
    try:
        to_close = _sweep_transaction(db, result, now, limits, policy, config)
    except Exception:
        db.rollback()
        raise
    if result.skipped:
        return result

    try:
        groups = [row[0] for row in db.execute(_GROUPS)]
        active = [Candidate(**row._mapping) for row in db.execute(_ACTIVE, {"now": now})]
        db.rollback()
    except Exception:
        db.rollback()
        raise
    result.groups, result.active = len(groups), len(active)
    if groups:
        # Skupiny se střídají (začátek se posouvá s časem): při malém globálním rozpočtu ho nevyčerpá vždy tatáž.
        start = int(now.timestamp() // max(1.0, float(settings.HW_DISPATCH_TICK_SECONDS))) % len(groups)
        global_limit = (limits or circuits.dispatch_limits()).global_limit
        for group_id in groups[start:] + groups[:start]:
            if result.broker_down:
                break
            if result.active + len(result.released) >= global_limit:
                # Globální rozpočet je plný (podle stavu na začátku ticku + toho, co tick právě převzal): další
                # skupiny se ani nečtou. Sloty uvolněné mezitím doplní signál z executoru nebo příští tick.
                result.blocked["GLOBAL_BUDGET"] += 1
                break
            _run_group(db, result, release, group_id, now, limits, policy, config, owner or _OWNER, active=active)
            active = None      # další skupina si aktivní operace přečte čerstvě (předchozí právě převzala)
    for operation_id, transition in to_close:
        try:
            hw_ops._close_operation(db, operation_id, transition, message=hw_ops._LEASE_EXPIRED_OUTCOME.message, run=None)
            result.closed += 1
        except Exception:  # noqa: BLE001 — jedna operace nesmí zastavit tick
            db.rollback()
            result.errors += 1
            logger.exception("hardware_dispatch_close_failed", extra={"operation_id": str(operation_id)})

    expired = hw_ops.Transition(OperationStatus.EXPIRED, hw_ops.FailureClass.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED")
    for operation_id in result.deadline_expired:
        try:
            hw_ops._close_operation(db, operation_id, expired, message="Operace nebyla provedena do termínu a už se neodešle", run=None)
        except Exception:  # noqa: BLE001
            db.rollback()
            result.errors += 1
            logger.exception("hardware_dispatch_expire_failed", extra={"operation_id": str(operation_id)})
    _log_summary(result)
    return result


def refill(
    db: Session, release: Callable[[uuid.UUID, uuid.UUID], None], group_id: uuid.UUID, *, now: datetime | None = None,
    limits: DispatchLimits | None = None, policy: CircuitPolicy | None = None, config: TickConfig | None = None,
    owner: str | None = None,
) -> TickResult:
    """
    8A-SCALE-1F (ADR 8A-SCALE-1F/1): DOPLNĚNÍ volných slotů jedné skupiny rozpočtu hned, jak se uvolní — bez
    čekání na tick. Stejný férový výběr a stejné převzetí pod zámkem rozpočtů jako v ticku (`_dispatch_group`),
    jen bez sweepu: propadlá převzetí, circuity, parkování a uvolňování po obnově zůstávají ticku. Rozpočty jsou
    tvrdý limit i při souběžných doplněních — "spočítej aktivní -> převezmi" se serializuje zámkem rozpočtů.
    """
    now = now or _utcnow()
    result = TickResult(tick_id=uuid.uuid4().hex, refill=True)
    hw_ops._end_transaction(db)
    _run_group(db, result, release, group_id, now, limits, policy or circuits.circuit_policy(), config or tick_config(),
               owner or _OWNER)
    _log_summary(result)
    return result


def _log_summary(result: TickResult) -> None:
    if (result.released or result.parked or result.recovered or result.closed or result.reconnect_released or result.errors
            or result.deadline_expired or result.store_mode_blocked or result.lost_attempts):
        logger.info("hardware_dispatch_refill" if result.refill else "hardware_dispatch_tick", extra=result.as_dict())


def _run_group(db: Session, result: TickResult, release, group_id, now: datetime, limits: DispatchLimits | None,
               policy: CircuitPolicy, config: TickConfig, owner: str, *, active: list | None = None) -> None:
    """Výběr + převzetí jedné skupiny (jedna krátká transakce) a zveřejnění až PO commitu."""
    handled = len(result.store_mode_blocked)
    try:
        released, adapter_key = _dispatch_group(db, result, group_id, now, limits, policy, config, owner, active=active)
    except Exception:
        # Nic z rozpracovaného výběru neplatí: žádná operace není "uvolněná" jen proto, že to tvrdil objekt
        # v paměti — pravdou je PostgreSQL a ten transakci zahodil.
        db.rollback()
        raise
    # 8A-2B-11: prodejna není LIVE -> čekající odeslání se nečeká, ruší se (pod zámkem zařízení, mimo výběr).
    for operation_id, mode in result.store_mode_blocked[handled:]:
        try:
            hw_ops.close_for_store_mode(db, operation_id, mode)
        except Exception:  # noqa: BLE001
            db.rollback()
            result.errors += 1
            logger.exception("hardware_dispatch_store_mode_cancel_failed", extra={"operation_id": str(operation_id)})
    _publish(db, result, release, released, adapter_key)


def _publish(db: Session, result: TickResult, release, released: list, adapter_key: str | None) -> None:
    routed = getattr(release, "accepts_adapter", False)
    for operation_id, token in released:
        if result.broker_down:   # broker je dole: další pokusy by jen blokovaly — lease se vrátí hned, nic se neztratí
            result.publish_failed += 1
            result.errors += 1
            _return_lease(db, operation_id, token)
            continue
        try:
            if routed:
                release(operation_id, token, adapter_key)
            else:
                release(operation_id, token)
            result.published += 1
        except Exception as exc:  # noqa: BLE001 — nedostupný broker / chyba executoru: operace zůstává v PostgreSQL
            result.broker_down = isinstance(exc, (BrokerUnavailable, ConnectionError, TimeoutError))
            db.rollback()
            result.publish_failed += 1
            result.errors += 1
            logger.exception("hardware_dispatch_publish_failed", extra={"operation_id": str(operation_id), "correlation_id": result.tick_id})
            _return_lease(db, operation_id, token)


def _return_lease(db: Session, operation_id: uuid.UUID, token: uuid.UUID) -> None:
    """Zveřejnění selhalo: lease dispatcheru se vrátí hned (jen pokud ho stále drží tento token), s krátkým
    odstupem, aby nedostupný broker neznamenal smyčku. Když nejde ani to, lease propadne sám."""
    try:
        db.execute(_UNCLAIM, {"id": operation_id, "token": token, "retry_at": _utcnow() + timedelta(seconds=settings.HW_DISPATCH_TICK_SECONDS)})
        db.commit()
    except Exception:  # noqa: BLE001
        db.rollback()
        logger.exception("hardware_dispatch_return_lease_failed", extra={"operation_id": str(operation_id)})


def _sweep_transaction(db: Session, result: TickResult, now: datetime, limits: DispatchLimits | None,
                       policy: CircuitPolicy, config: TickConfig) -> list:
    """SWEEP ticku: propadlá převzetí (+ otevřené pokusy mrtvých executorů), termíny, circuity, uvolnění po obnově,
    zkoušky a parkování. Rozpočty nepočítá, proto drží jen zámek sweepu — přímé provedení ani doplnění na něj nečeká."""
    if not circuits.lock_sweep(db):
        db.rollback()
        result.skipped = "concurrent_tick"
        return []

    result.recovered, to_close, result.lost_attempts = _recover_expired_leases(db, now, config.recovery_batch)
    result.lost_attempts += _close_orphan_attempts(db, now)
    # 8A-2B-8: čekající operace, jejíž termín vypršel, expiruje VČAS — i zaparkovaná za OPEN circuitem, kterou by
    # jinak nikdo nepřevzal (uzavře se po commitu pod zámkem zařízení, stejně jako při převzetí executorem).
    result.deadline_expired = [row[0] for row in db.execute(_DEADLINE_DUE, {"now": now, "batch": settings.HW_DISPATCH_DEADLINE_BATCH})]

    rows = (db.query(HardwareCircuit).filter(text(CIRCUIT_ATTENTION)).order_by(HardwareCircuit.scope_key)
            .populate_existing().with_for_update().all())
    for circuit in rows:
        previous = circuit.state
        if advance(circuit, policy, now) and circuit.state != previous:
            circuits._log_transition(circuit, previous)
            circuits.mirror_to_connection(db, circuit)

    result.reconnect_released = _release_after_close(
        db, rows, _Blocking(rows, include_probing=True), now, config, policy, limits)
    result.probes = _choose_probes(db, rows, now, policy)
    probes = [circuit.probe_operation_id for circuit in rows if circuit.probe_operation_id is not None]
    result.parked = _park_blocked(db, _Blocking(rows, include_probing=True), probes, now, config.park_batch)
    db.commit()
    return to_close


def _read_lanes(db: Session, group_id, cursor, wanted: int, skip_stores: list, skip_lanes: list) -> tuple[list, bool]:
    """Řady [(prodejna, řada, priorita)] v pořadí rotace prodejen za `cursor` (s přetočením na začátek) — jeden příkaz.
    Vrací i příznak, že čtení narazilo na limit: poslední prodejna pak může být neúplná a další prodejny existují."""
    rows = db.execute(_LANES, {
        "g": group_id, "skip_stores": skip_stores, "skip_lanes": skip_lanes, "after": cursor or _NIL, "low": _NIL,
        "high": _MAX, "limit": wanted,
    }).all()
    pairs = [(row.store, row.lane, row.priority) for row in rows][:wanted]
    return pairs, len(rows) >= wanted


def _dispatch_group(db: Session, result: TickResult, group_id, now: datetime, limits: DispatchLimits | None,
                    policy: CircuitPolicy, config: TickConfig, owner: str, *, active: list | None = None) -> tuple[list, str | None]:
    """
    FÉROVÝ VÝBĚR A PŘEVZETÍ jedné skupiny rozpočtu — jedna krátká transakce (ADR 8A-SCALE-1F/1, /3, /5):

        a  aktivní operace (bez zámku) -> kolik je volno, které prodejny / gateway jsou plné
        b  kurzor rotace, vlastní rozpočet a adaptér skupiny; circuity skupiny (čtení bez zámku)
        c  řady prodejen ZA kurzorem (skip-scan, jen tolik, kolik je volných slotů)
        d  kandidáti těchto řad (čtení BEZ zámku, 8A-SCALE-2F)
        e  ZÁMEK ROZPOČTŮ — odtud do commitu: čerstvě aktivní operace, režimy prodejen, férový výběr v Pythonu
           (dispatch.select), převzetí JEDNÍM příkazem (teprve on zamkne řádky, SKIP LOCKED + nové ověření), kurzor
    Zámek rozpočtů se tedy drží jen přes samotné převzetí, ne přes čtení fronty; řádkové zámky operací jen přes
    převzetí. Vrací ([(ID, token)], adaptér).
    """
    base = limits or circuits.dispatch_limits()
    if active is None:
        active = [Candidate(**row._mapping) for row in db.execute(_ACTIVE, {"now": now})]
    usage = Usage(active)
    free = base.global_limit - usage.total
    if free <= 0:
        result.blocked["GLOBAL_BUDGET"] += 1
        db.rollback()
        return [], None
    state = db.execute(_GROUP_STATE, {"g": group_id}).one()
    cursor, adapter_key = state.cursor, state.adapter_key
    if limits is None or not limits.provider_overrides:
        override = provider_limit_of(state.limits)
        if override is not None:
            base = replace(base, provider_overrides={group_id: override})
    rows = (db.query(HardwareCircuit).filter(text(CIRCUIT_ATTENTION), HardwareCircuit.provider_connection_id == group_id)
            .order_by(HardwareCircuit.scope_key).populate_existing().all())
    view = CircuitView(rows, policy)
    blocking = _Blocking(rows, include_probing=False)   # HALF_OPEN se zkouškou: řada zůstává viditelná kvůli zkoušce
    if any(c.throttled_until is not None and now < c.throttled_until for c in rows):
        result.blocked["CONNECTIVITY"] += 1
        db.rollback()
        return [], adapter_key

    def limit_of(scope: CircuitScope, limit: int, store_id=None, gateway_id=None) -> int:
        return effective_limit(limit, view.by_key.get(scope_key(scope, group_id, store_id, gateway_id)), policy, now)

    has_connection = adapter_key is not None or state.limits is not None or group_id in usage.providers or bool(rows)
    if has_connection:
        free = min(free, limit_of(CircuitScope.PROVIDER_CONNECTION, base.provider(group_id)) - usage.providers[group_id])
        if free <= 0:
            result.blocked["PROVIDER_BUDGET"] += 1
            db.rollback()
            return [], adapter_key
    skip_stores = [store for store, count in usage.stores.items()
                   if count >= limit_of(CircuitScope.STORE, base.store_limit, store_id=store)]
    # Řada, která teď nemůže dostat slot, se vůbec nečte — velká fronta za plným rozpočtem nic nestojí. (Řada bez
    # gateway se čte vždy: její operace za otevřeným circuitem zaparkuje až vyhodnocení.)
    skip_lanes = {gateway for gateway, count in usage.gateways.items()
                  if count >= limit_of(CircuitScope.GATEWAY, base.gateway_limit, gateway_id=gateway)} | blocking.gateways
    if skip_stores:
        result.blocked["STORE_BUDGET"] += len(skip_stores)
    if skip_lanes:
        result.blocked["CONNECTIVITY" if blocking.gateways else "GATEWAY_BUDGET"] += len(skip_lanes)

    skip_verify = usage.verify >= base.verify_limit
    skip_maintenance = usage.maintenance >= base.maintenance_limit
    if skip_maintenance:
        result.blocked["MAINTENANCE_SHARE"] += 1
    kinds = (False,) if skip_verify else (False, True)
    per_round = max(1, config.store_round)
    wanted = _LANES_PER_STORE * math.ceil(free / per_round) + _LANE_MARGIN
    candidates, lanes_read, after = [], 0, cursor
    for _ in range(_LANE_PASSES):
        pairs, truncated = _read_lanes(db, group_id, after, wanted, skip_stores, list(skip_lanes))
        if not pairs:
            break
        if truncated and len({store for store, _lane, _priority in pairs}) > 1:
            last = pairs[-1][0]                       # poslední prodejna může být neúplná -> až příště
            pairs = [pair for pair in pairs if pair[0] != last]
        lanes_read += len({lane for _store, lane, _priority in pairs})
        stores = len({store for store, _lane, _priority in pairs})
        per_store = min(base.store_limit, max(per_round, math.ceil(free / stores)))
        k = min(per_store, base.gateway_limit, free) + 1
        probes = [(lane, priority, verify) for _store, lane, priority in pairs for verify in kinds
                  if not (skip_maintenance and priority >= Priority.MAINTENANCE)]
        if not probes:
            break
        candidates.extend(Candidate(**row._mapping) for row in db.execute(_CANDIDATES, {
            "lanes": [lane for lane, _p, _v in probes], "priorities": [priority for _l, priority, _v in probes],
            "verifies": [verify for _l, _p, verify in probes], "now": now, "k": k, "g": group_id,
            "busy_devices": list(usage.devices),
        }))
        if len(candidates) >= free or not truncated:
            break
        after = pairs[-1][0]                          # přečtené prodejny neměly dost splatné práce: čti dál
    result.lanes += lanes_read
    result.candidates += len(candidates)
    if not candidates:
        db.rollback()
        return [], adapter_key

    # --- převzetí: zámek rozpočtů jen odtud do commitu ---
    if not circuits.lock_budgets(db):
        result.blocked["BUDGET_LOCK_TIMEOUT"] += 1
        return [], adapter_key
    fresh = [Candidate(**row._mapping) for row in db.execute(_ACTIVE, {"now": now})]
    usage = Usage(fresh)
    free = base.global_limit - usage.total
    # Kandidát, kterého mezitím převzalo jiné doplnění (kandidáti nejsou zamčení), je teď aktivní: nevybírá se znovu.
    taken = {item.id for item in fresh}
    candidates = [item for item in candidates if item.id not in taken]
    if free <= 0:
        result.blocked["GLOBAL_BUDGET"] += 1
        db.rollback()
        return [], adapter_key
    # 8A-2B-11: režimy prodejen mimo LIVE — JEDEN dotaz (částečný index), čtený pod zámkem rozpočtů: přepnutí
    # režimu bere stejný zámek, takže výběr nikdy neuvolní odeslání podle starého režimu.
    store_modes = store_mode_lookup.load_non_live(db)
    selection = select_fair(candidates, usage, base, view, now, cursor=cursor, max_release=free, store_modes=store_modes,
                            per_round=per_round)
    result.decisions.extend(selection.decisions)
    to_park = []
    for decision in selection.decisions:
        parked = False
        if not decision.released and decision.block.reason is BlockReason.STORE_MODE:
            result.blocked[decision.block.reason.value] += 1
            result.store_mode_blocked.append((decision.candidate.id, decision.block.detail))
            _log_decision(decision, result.tick_id)
            continue
        if not decision.released:
            result.blocked[decision.block.reason.value] += 1
            # Kandidát za otevřeným circuitem, kterého hromadné parkování (podle řad) nezachytilo —
            # typicky zařízení bez gateway. Ověření (dotaz) se neparkuje.
            parked = decision.block.connectivity and not decision.candidate.verification
            if parked:
                to_park.append(decision.candidate.id)
        _log_decision(decision, result.tick_id, parked=parked)
    if to_park:
        to_park = [row[0] for row in db.execute(_PARK_IDS, {"ids": to_park, "message": _PARK_MESSAGE})]
        if to_park:
            _show_waiting_items(db, to_park, now)
        result.parked += len(to_park)
    if not selection.released:
        if to_park:
            db.commit()
        else:
            db.rollback()
        return [], adapter_key

    tokens = [uuid.uuid4() for _ in selection.released]
    ids = [item.id for item in selection.released]
    claimed = {row[0] for row in db.execute(_CLAIM, {"ids": ids, "tokens": tokens, "owner": owner[:128], "now": now,
                                                      "expires": now + timedelta(seconds=config.lease_seconds)})}
    if len(claimed) < len(ids):
        result.blocked["TAKEN"] += len(ids) - len(claimed)
    db.execute(_CURSOR_WRITE, {"g": group_id, "cursor": selection.cursor, "now": now})
    db.commit()
    released = [(operation_id, token) for operation_id, token in zip(ids, tokens) if operation_id in claimed]
    result.released.extend(released)
    return released, adapter_key
