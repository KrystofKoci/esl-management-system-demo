"""
8A-2B-11: POROVNÁNÍ CEN S POKLADNOU (master §38, §67 bod 1). Rozdíly se HLÁSÍ, nikdy neopravují.

DVA DRUHY (tabulka `pos_price_differences`, sloupec `kind`):

    PRICE_PARITY   prodejny v LIVE i SHADOW. Naše vypočtená prodejní cena pro (prodejna, produkt) proti ceně
                   pokladny platné ve stejném čase. „Naše cena“ = desired cena cenovek s tím produktem v prodejně,
                   tedy výsledek kanonického pricing resolveru při poslední přípravě obsahu (cenová pravidla se tu
                   NEpočítají znovu). Kategorie:
                       DIFFERS     ceny se liší
                       ROUNDING    liší se jen zaokrouhlením (na POS_ROUNDING_UNIT, nebo nejvýš o haléř)
                       ONLY_OURS   produkt máme na cenovce, pokladna pro něj cenu nemá
                       ONLY_POS    pokladna má cenu produktu, který v prodejně na žádné cenovce není
    SHELF_POS      jen prodejny v LIVE, jen zařízení s POTVRZENÝM obsahem. Cena, kterou cenovka prokazatelně
                   ukazuje (z RenderInput potvrzeného CANONICAL artefaktu), proti ceně pokladny. Jakýkoliv rozdíl
                   je DIFFERS (zaokrouhlení se tu neodpouští). `mismatch_since` = začátek OKNA NESOULADU: začátek
                   platnosti ceny v pokladně (nebo pozdější okamžik, kdy cenovka dostala jiný obsah); okno končí
                   potvrzením cenovky se shodnou cenou (`resolved_at`, `window_seconds`).

BĚH (`run_for_tenant`) je množinový: příkaz porovná celou část prodejen (POS_COMPARE_STORE_CHUNK) — žádná smyčka přes
produkty ani jednotlivá zařízení. 8A-SCALE-1G (ADR 8A-SCALE-1G/7): prodejny se porovnávají po částech, každá část je
vlastní krátká transakce (dřív jedna transakce přes celou síť: 2,4–3,1 s při 100 000 cenovkách). 8A-SCALE-2F bod 5
(ADR 8A-SCALE-2F/10): data části připraví JEDEN čtecí příkaz (`_COMPARE`) pro všechny druhy — ceny pokladny a obsah
cenovek se připraví jednou; vrátí nalezené rozdíly (s příznakem, zda se liší od otevřeného rozdílu) a ID otevřených
rozdílů, které běh nenašel. Zápis (upsert na částečný unikátní index otevřených rozdílů) a uzavření pak běží po pevných
dávkách POS_COMPARE_WRITE_BATCH řádků, každá dávka vlastní transakce (po vývojovém běhu 8: práce v transakci neroste
s počtem rozdílů prodejny). Počet příkazů roste s počtem částí a dávek, ne s počtem produktů ani zařízení; měří se
a ukládá do `pos_comparison_runs.statements`.

VÝSTUPY: uložené běhy a rozdíly (retence POS_COMPARE_RETENTION_DAYS), čítače v souhrnu prodejny
(price_mismatch_count = otevřené PRICE_PARITY / DIFFERS; shelf_pos_mismatch_count, oldest_shelf_pos_mismatch_at)
a incident PRICE_MISMATCH na PRODEJNU (jen LIVE): otevře se, když nejstarší rozdíl regál ↔ pokladna překročí
SHELF_POS_MISMATCH_THRESHOLD_SECONDS, sám se uzavře, když takový rozdíl nezbývá; notifikace jen při otevření a
vyřešení. V SHADOW žádné incidenty — jen report. Incidenty stojí příkazy jen při PŘECHODU (otevření / uzavření).
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import event, select, text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.audit import SystemEvent
from app.models.pos import PosComparisonRun, PosPriceSource as PosPriceSourceRow
from app.models.tenant import Tenant
from app.services import pos_price_source
from app.services.notification_service import emit_event, resolve_event
from app.services.notifications import safe_enqueue

logger = logging.getLogger(__name__)

PRICE_MISMATCH = "PRICE_MISMATCH"
STORE_ENTITY = "Store"
ONLY_POS_SCOPES = ("ALL", "UNKNOWN_PRODUCT", "OFF")
_RUN_LOCK_KEY = 8_122_911        # pg_try_advisory_lock (relace): nejvýš jeden běh porovnání na tenant (klíč, tenant)

_POS_CURRENT = """
    SELECT DISTINCT ON (pp.store_id, pp.product_code)
           pp.store_id, pp.product_code AS code, pp.product_id, pp.price, pp.valid_from, pp.unit_price,
           pp.reference_price_30d
    FROM pos_prices pp
    JOIN stores s ON s.id = pp.store_id AND s.tenant_id = pp.tenant_id AND s.dispatch_mode IN ({modes})
    WHERE pp.tenant_id = :tenant AND pp.valid_from <= :now
    ORDER BY pp.store_id, pp.product_code, pp.valid_from DESC
"""
_UPSERT_TAIL = """
    ON CONFLICT (tenant_id, store_id, kind, product_code, device_id) WHERE resolved_at IS NULL
    DO UPDATE SET category = EXCLUDED.category, product_id = EXCLUDED.product_id, our_price = EXCLUDED.our_price,
                  pos_price = EXCLUDED.pos_price, shelf_price = EXCLUDED.shelf_price, difference = EXCLUDED.difference,
                  pos_valid_from = EXCLUDED.pos_valid_from,
                  mismatch_since = LEAST(pos_price_differences.mismatch_since, EXCLUDED.mismatch_since),
                  last_run_id = EXCLUDED.last_run_id, last_seen_at = EXCLUDED.last_seen_at
    -- 8A-SCALE-2F bod 5: trvající rozdíl beze změny se nepřepisuje (dřív každý běh přepsal všechny otevřené rozdíly,
    -- ~200 000 řádků při 250 000 cenovkách). last_run_id / last_seen_at = poslední běh, který rozdíl založil nebo
    -- změnil; „naposledy viděn“ otevřeného rozdílu dává API z posledního dokončeného běhu (ten ho neuzavřel).
    WHERE (pos_price_differences.category, pos_price_differences.product_id, pos_price_differences.our_price,
           pos_price_differences.pos_price, pos_price_differences.shelf_price, pos_price_differences.difference,
           pos_price_differences.pos_valid_from)
          IS DISTINCT FROM (EXCLUDED.category, EXCLUDED.product_id, EXCLUDED.our_price, EXCLUDED.pos_price,
                            EXCLUDED.shelf_price, EXCLUDED.difference, EXCLUDED.pos_valid_from)
       OR EXCLUDED.mismatch_since < pos_price_differences.mismatch_since
    RETURNING kind, (xmax = 0) AS is_new
"""
_COLUMNS = ("tenant_id, store_id, kind, category, product_id, product_code, device_id, our_price, pos_price, shelf_price, "
            "difference, pos_valid_from, mismatch_since, first_run_id, last_run_id, detected_at, last_seen_at")
# Uzavření rozdílu `o`, který běh už nenašel. Okamžik vyřešení = poslední událost, která nesoulad ukončila: potvrzení
# cenovky (historie) nebo nová cena pokladny. Když žádná není (prodejna přestala být porovnávána), platí čas běhu.
_RESOLVE_SET = """
UPDATE pos_price_differences x
SET resolved_at = r.at, window_seconds = GREATEST(0, CAST(extract(epoch FROM r.at - x.mismatch_since) AS integer))
FROM (
    SELECT o.id, CASE WHEN ev.at > o.mismatch_since THEN LEAST(ev.at, CAST(:now AS timestamptz)) ELSE CAST(:now AS timestamptz) END AS at
    FROM pos_price_differences o
    CROSS JOIN LATERAL (
        SELECT GREATEST(
            (SELECT max(h.confirmed_at) FROM shelf_price_history h WHERE o.device_id IS NOT NULL AND h.device_id = o.device_id),
            (SELECT max(pp.valid_from) FROM pos_prices pp WHERE pp.tenant_id = o.tenant_id AND pp.store_id = o.store_id
                AND pp.product_code = o.product_code AND pp.valid_from <= :now)) AS at
    ) ev
    WHERE o.tenant_id = :tenant AND o.resolved_at IS NULL AND {scope}
) r
WHERE x.id = r.id
"""

# --- 8A-2B-11B: volitelná pole pokladny × cenovka (jen LIVE, jen informačně) ----------------------------------------
# Dodá-li zdroj pokladny jednotkovou nebo referenční (30denní) cenu, porovná se s hodnotou, kterou prokazatelně
# ukazuje cenovka (RenderInput potvrzeného artefaktu). Rozdíl = druh UNIT_PRICE / REFERENCE_PRICE; kategorie ONLY_POS
# = cenovka údaj neukazuje. Nic se nevynucuje: tyto druhy nejdou do čítačů souhrnu ani do incidentu.
_ARTIFACT_PRICE = ("CASE WHEN (a.render_input->>'price') ~ '^[0-9]+([.][0-9]+)?$' "
                   "THEN CAST(a.render_input->>'price' AS numeric(12, 2)) END")


def _artifact_number(field: str) -> str:
    return (f"CASE WHEN (a.render_input->>'{field}') ~ '^[0-9]+([.][0-9]+)?$' "
            f"THEN CAST(a.render_input->>'{field}' AS numeric(12, 2)) END")


# --- jeden porovnávací příkaz na část prodejen (8A-SCALE-2F bod 5, ADR 8A-SCALE-2F/10) --------------------------------
# Všechna tři porovnání v JEDNOM příkazu. Ceny pokladny (`pos`) a potvrzený obsah cenovek (`shelf`: jedno čtení
# artefaktu na zařízení dá cenu, jednotkovou i referenční cenu) se připraví jednou a spojí se s oběma stranami;
# historie cenovky (začátek okna nesouladu) se čte jen u zařízení, jejichž cena se od pokladny liší. Jeden upsert
# zapíše všechny druhy. Dřív tři příkazy (v bodu 5 ještě po rozsazích zařízení), každý se svým `pos`; artefakty
# četl regál × pokladna i volitelná pole a historie se četla u každé cenovky.
#
#   cenová parita (LIVE + SHADOW)  naše vypočtená prodejní cena pro (prodejna, produkt) × cena pokladny
#   regál × pokladna (jen LIVE)    cena potvrzeného obsahu cenovky × cena pokladny, kategorie vždy DIFFERS
#   volitelná pole (jen LIVE)      jednotková / referenční cena cenovky × pokladna (UNIT_PRICE / REFERENCE_PRICE)
_COMPARE = text(f"""
WITH pos AS MATERIALIZED ({_POS_CURRENT.format(modes="'LIVE', 'SHADOW'")}),
ours AS ({pos_price_source.OUR_PRICES.format(modes="'LIVE', 'SHADOW'")}),
joined AS (
    SELECT COALESCE(o.store_id, x.store_id) AS store_id, COALESCE(o.code, x.code) AS code,
           COALESCE(o.product_id, x.product_id) AS product_id, o.price AS our_price, x.price AS pos_price,
           x.valid_from AS pos_valid_from, o.changed_at
    FROM ours o FULL JOIN pos x ON x.store_id = o.store_id AND x.code = o.code
),
parity AS (
    SELECT j.*, CASE
        WHEN j.pos_price IS NULL THEN 'ONLY_OURS'
        WHEN j.our_price IS NULL THEN 'ONLY_POS'
        WHEN j.our_price = j.pos_price THEN NULL
        WHEN abs(j.our_price - j.pos_price) <= 0.01 OR round(j.our_price / :unit) * :unit = j.pos_price
             OR round(j.pos_price / :unit) * :unit = j.our_price THEN 'ROUNDING'
        ELSE 'DIFFERS' END AS category
    FROM joined j
),
shelf AS MATERIALIZED (
    SELECT d.id AS device_id, d.store_id, d.assigned_product_id AS product_id, p.ean AS code, d.confirmed_at,
           d.confirmed_fingerprint, shown.price AS shelf_price, shown.unit_price, shown.reference_price
    FROM esl_devices d
    JOIN stores s ON s.id = d.store_id AND s.tenant_id = d.tenant_id AND s.dispatch_mode = 'LIVE'
    JOIN products p ON p.id = d.assigned_product_id AND p.tenant_id = d.tenant_id
    CROSS JOIN LATERAL (
        SELECT {_ARTIFACT_PRICE} AS price, {_artifact_number("unit_price")} AS unit_price,
               {_artifact_number("reference_price_30d")} AS reference_price
        FROM rendered_artifacts a
        WHERE a.tenant_id = d.tenant_id AND a.kind = 'CANONICAL' AND a.content_fingerprint = d.confirmed_fingerprint
        ORDER BY a.created_at DESC LIMIT 1
    ) shown
    WHERE d.tenant_id = :tenant AND d.lifecycle_status = 'ACTIVE' AND d.confirmed_fingerprint IS NOT NULL
      AND COALESCE(p.ean, '') <> ''
),
shelf_diff AS MATERIALIZED (
    SELECT sh.device_id, sh.store_id, sh.product_id, sh.code, sh.confirmed_at, sh.confirmed_fingerprint, sh.shelf_price,
           x.price AS pos_price, x.valid_from
    FROM shelf sh JOIN pos x ON x.store_id = sh.store_id AND x.code = sh.code
    WHERE sh.shelf_price IS NOT NULL AND sh.shelf_price <> x.price
),
legal AS (
    SELECT sh.store_id, sh.product_id, sh.code, sh.device_id, sh.confirmed_at AS shown_since, x.valid_from,
           'UNIT_PRICE' AS kind, sh.unit_price AS shelf_value, x.unit_price AS pos_value
    FROM shelf sh JOIN pos x ON x.store_id = sh.store_id AND x.code = sh.code WHERE x.unit_price IS NOT NULL
    UNION ALL
    SELECT sh.store_id, sh.product_id, sh.code, sh.device_id, sh.confirmed_at, x.valid_from, 'REFERENCE_PRICE',
           sh.reference_price, x.reference_price_30d
    FROM shelf sh JOIN pos x ON x.store_id = sh.store_id AND x.code = sh.code WHERE x.reference_price_30d IS NOT NULL
),
found AS (
    SELECT d.store_id, 'PRICE_PARITY' AS kind, d.category, d.product_id, d.code, CAST(NULL AS uuid) AS device_id,
           d.our_price, d.pos_price, CAST(NULL AS numeric) AS shelf_price, d.our_price - d.pos_price AS difference,
           d.pos_valid_from, COALESCE(GREATEST(d.pos_valid_from, d.changed_at), CAST(:now AS timestamptz)) AS mismatch_since
    FROM parity d
    WHERE d.category IS NOT NULL
      AND (d.category <> 'ONLY_POS' OR :only_pos = 'ALL' OR (:only_pos = 'UNKNOWN_PRODUCT' AND d.product_id IS NULL))
    UNION ALL
    SELECT sd.store_id, 'SHELF_POS', 'DIFFERS', sd.product_id, sd.code, sd.device_id, NULL, sd.pos_price, sd.shelf_price,
           sd.shelf_price - sd.pos_price, sd.valid_from,
           COALESCE(GREATEST(sd.valid_from, COALESCE(first_shown.at, sd.confirmed_at)), sd.valid_from)
    FROM shelf_diff sd
    LEFT JOIN LATERAL (
        SELECT max(h.confirmed_at) AS at FROM shelf_price_history h
        WHERE h.device_id = sd.device_id AND h.content_fingerprint = sd.confirmed_fingerprint
    ) first_shown ON true
    UNION ALL
    SELECT q.store_id, q.kind, CASE WHEN q.shelf_value IS NULL THEN 'ONLY_POS' ELSE 'DIFFERS' END, q.product_id, q.code,
           q.device_id, NULL, q.pos_value, q.shelf_value, q.shelf_value - q.pos_value, q.valid_from,
           COALESCE(GREATEST(q.valid_from, q.shown_since), q.valid_from)
    FROM legal q
    WHERE q.shelf_value IS DISTINCT FROM q.pos_value
),
-- 8A-SCALE-2F po běhu 8: příkaz jen ČTE. Vrátí nalezené rozdíly (`changed` = trvající rozdíl beze změny se nezapisuje),
-- ID otevřených rozdílů prodejen části, které běh nenašel (uzavřou se), a čítače části. Zápis běží po dávkách.
missing AS (
    SELECT o.id FROM pos_price_differences o
    WHERE o.tenant_id = :tenant AND o.resolved_at IS NULL AND o.store_id = ANY(CAST(:stores AS uuid[]))
      AND NOT EXISTS (SELECT 1 FROM found f WHERE f.store_id = o.store_id AND f.kind = o.kind
                      AND f.code = o.product_code AND f.device_id IS NOT DISTINCT FROM o.device_id)
)
SELECT 'F' AS op, f.store_id, f.kind, f.category, f.product_id, f.code, f.device_id, f.our_price, f.pos_price,
       f.shelf_price, f.difference, f.pos_valid_from, f.mismatch_since,
       NOT EXISTS (
           SELECT 1 FROM pos_price_differences e
           WHERE e.tenant_id = :tenant AND e.store_id = f.store_id AND e.kind = f.kind AND e.product_code = f.code
             AND e.device_id IS NOT DISTINCT FROM f.device_id AND e.resolved_at IS NULL
             AND (e.category, e.product_id, e.our_price, e.pos_price, e.shelf_price, e.difference, e.pos_valid_from)
                 IS NOT DISTINCT FROM (f.category, f.product_id, f.our_price, f.pos_price, f.shelf_price, f.difference,
                                       f.pos_valid_from)
             AND e.mismatch_since <= f.mismatch_since) AS changed,
       CAST(NULL AS uuid) AS close_id, CAST(NULL AS bigint[]) AS stats
FROM found f
UNION ALL
SELECT 'C', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, m.id, NULL FROM missing m
UNION ALL
SELECT 'S', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       ARRAY[(SELECT count(*) FROM joined), (SELECT count(DISTINCT store_id) FROM joined),
             (SELECT count(*) FROM shelf WHERE shelf_price IS NOT NULL)]
""")

# 8A-SCALE-1G: porovnání po částech prodejen. Každé spojení s prodejnou dostane podmínku na prodejny části — tytéž
# příkazy, jen nad částí sítě (prodejny jedné části se nepřekrývají s jinou, součty čítačů sedí).
_STORE_SCOPE = "JOIN stores s ON s.id = ANY(CAST(:stores AS uuid[])) AND "


def _scoped(statement, joins: int):
    sql = statement.text
    if sql.count("JOIN stores s ON ") != joins:
        raise RuntimeError("pos_comparison: neočekávaný tvar příkazu (spojení s prodejnou)")
    return text(sql.replace("JOIN stores s ON ", _STORE_SCOPE))


_COMPARE = _scoped(_COMPARE, 3)
_STORES = text("SELECT s.id FROM stores s WHERE s.tenant_id = :tenant AND s.dispatch_mode IN ('LIVE', 'SHADOW') ORDER BY s.id")
# Otevřené rozdíly prodejen, které se tímto během neporovnávaly (přešly do PAUSED, zanikly): všechny jsou nenalezené.
# Porovnávané prodejny vrací `_COMPARE` (řádky „C“). Obojí se uzavírá po dávkách `_CLOSE`.
_OPEN_ELSEWHERE = text("""
SELECT id FROM pos_price_differences
WHERE tenant_id = :tenant AND resolved_at IS NULL AND NOT (store_id = ANY(CAST(:stores AS uuid[]))) ORDER BY id
""")
_CLOSE = text(_RESOLVE_SET.format(scope="o.id = ANY(CAST(:ids AS uuid[]))"))
# Dávka zápisu (8A-SCALE-2F po běhu 8): nalezené rozdíly, které se liší od otevřeného rozdílu (nebo žádný není).
_UPSERT_BATCH = text(f"""
INSERT INTO pos_price_differences ({_COLUMNS})
SELECT :tenant, u.store_id, u.kind, u.category, u.product_id, u.code, u.device_id, u.our_price, u.pos_price,
       u.shelf_price, u.difference, u.pos_valid_from, u.mismatch_since, :run, :run, :now, :now
FROM unnest(CAST(:store_ids AS uuid[]), CAST(:kinds AS text[]), CAST(:categories AS text[]), CAST(:product_ids AS uuid[]),
            CAST(:codes AS text[]), CAST(:device_ids AS uuid[]), CAST(:our AS numeric[]), CAST(:pos AS numeric[]),
            CAST(:shelf AS numeric[]), CAST(:diff AS numeric[]), CAST(:valid AS timestamptz[]),
            CAST(:since AS timestamptz[]))
     AS u(store_id, kind, category, product_id, code, device_id, our_price, pos_price, shelf_price, difference,
          pos_valid_from, mismatch_since)
{_UPSERT_TAIL}
""")
_COUNTS = text("""
SELECT kind, category, count(*) AS n FROM pos_price_differences
WHERE tenant_id = :tenant AND resolved_at IS NULL GROUP BY kind, category
""")
# Čítače souhrnu prodejny hned po běhu (periodický přepočet souhrnu počítá totéž ze stejné tabulky).
SUMMARY_COUNTS = """
    SELECT store_id,
           count(*) FILTER (WHERE kind = 'PRICE_PARITY' AND category = 'DIFFERS') AS price_mismatch_count,
           count(*) FILTER (WHERE kind = 'SHELF_POS') AS shelf_pos_mismatch_count,
           min(mismatch_since) FILTER (WHERE kind = 'SHELF_POS') AS oldest_shelf_pos_mismatch_at
    FROM pos_price_differences
    WHERE resolved_at IS NULL {scope}
    GROUP BY store_id
"""
_SUMMARY = text(f"""
UPDATE store_operational_summary s
SET price_mismatch_count = COALESCE(c.price_mismatch_count, 0), shelf_pos_mismatch_count = COALESCE(c.shelf_pos_mismatch_count, 0),
    oldest_shelf_pos_mismatch_at = c.oldest_shelf_pos_mismatch_at
FROM (SELECT st.id AS store_id, c.price_mismatch_count, c.shelf_pos_mismatch_count, c.oldest_shelf_pos_mismatch_at
      FROM stores st LEFT JOIN ({SUMMARY_COUNTS.format(scope="AND tenant_id = :tenant")}) c ON c.store_id = st.id
      WHERE st.tenant_id = :tenant) c
WHERE s.tenant_id = :tenant AND s.store_id = c.store_id
  AND (s.price_mismatch_count, s.shelf_pos_mismatch_count, s.oldest_shelf_pos_mismatch_at) IS DISTINCT FROM
      (COALESCE(c.price_mismatch_count, 0), COALESCE(c.shelf_pos_mismatch_count, 0), c.oldest_shelf_pos_mismatch_at)
""")
_OVER_THRESHOLD = text("""
SELECT x.store_id, count(*) AS n, min(x.mismatch_since) AS oldest
FROM pos_price_differences x JOIN stores s ON s.id = x.store_id AND s.dispatch_mode = 'LIVE'
WHERE x.tenant_id = :tenant AND x.resolved_at IS NULL AND x.kind = 'SHELF_POS' AND x.mismatch_since <= :cutoff
GROUP BY x.store_id
""")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class _StatementCounter:
    """Počítá SQL příkazy spojení po dobu běhu (důkaz, že běh je množinový)."""

    def __init__(self, db: Session):
        self.connection, self.count = db.connection(), 0

    def _on_execute(self, *_args) -> None:
        self.count += 1

    def __enter__(self):
        event.listen(self.connection, "before_cursor_execute", self._on_execute)
        return self

    def __exit__(self, *_exc) -> None:
        event.remove(self.connection, "before_cursor_execute", self._on_execute)


def run_for_tenant(
    db: Session, tenant_id: uuid.UUID, *, origin: str = "SCHEDULED", requested_by: uuid.UUID | None = None,
    now: datetime | None = None, sync_source: bool = True,
) -> dict:
    """
    Jeden běh porovnání tenantu (viz hlavička modulu). Pořadí: dotažení cen ze zdroje -> po částech prodejen cenová
    parita, regál × pokladna a volitelná pole -> uzavření nenalezených rozdílů -> čítače souhrnu -> záznam běhu; pak
    incidenty (jen přechody). 8A-SCALE-1G: každá část prodejen je vlastní krátká transakce; souběžný běh téhož tenantu
    vylučuje zámek relace na vyhrazeném spojení bez otevřené transakce (uzavření rozdílů tak vidí jen části tohoto běhu)
    a přeskočí se (`skipped`). Volající předává session bez rozpracované práce. Commituje.
    """
    now = now or _utcnow()
    if db.in_transaction():
        db.commit()
    lock = _acquire_run_lock(db, tenant_id)
    if lock is None:
        return {"skipped": "overlap"}
    try:
        return _run_locked(db, tenant_id, origin=origin, requested_by=requested_by, now=now, sync_source=sync_source)
    finally:
        _release_run_lock(lock, tenant_id)


def _acquire_run_lock(db: Session, tenant_id: uuid.UUID):
    """Zámek relace na vyhrazeném spojení v AUTOCOMMIT: drží se přes transakce částí, sám žádnou transakci nedrží."""
    bind = db.get_bind()
    connection = getattr(bind, "engine", bind).connect().execution_options(isolation_level="AUTOCOMMIT")
    try:
        if connection.execute(text("SELECT pg_try_advisory_lock(:key, hashtext(:tenant))"),
                              {"key": _RUN_LOCK_KEY, "tenant": str(tenant_id)}).scalar():
            return connection
    except Exception:
        connection.close()
        raise
    connection.close()
    return None


def _release_run_lock(connection, tenant_id: uuid.UUID) -> None:
    try:
        connection.execute(text("SELECT pg_advisory_unlock(:key, hashtext(:tenant))"),
                           {"key": _RUN_LOCK_KEY, "tenant": str(tenant_id)})
    finally:
        connection.close()


def _run_locked(db: Session, tenant_id: uuid.UUID, *, origin: str, requested_by: uuid.UUID | None, now: datetime,
                sync_source: bool) -> dict:
    source = pos_price_source.source_of(db, tenant_id)
    run_id = uuid.uuid4()
    params = {"tenant": tenant_id, "now": now, "run": run_id, "unit": Decimal(str(settings.POS_ROUNDING_UNIT)),
              "only_pos": _only_pos_scope(source)}
    synced: dict = {}
    run = PosComparisonRun(id=run_id, tenant_id=tenant_id, origin=origin, requested_by=requested_by, started_at=now)
    with _StatementCounter(db) as counter:
        db.add(run)
        db.flush()
        if sync_source and source is not None and source.is_active:
            synced = pos_price_source.build_source(source.kind, source.config).sync(db, tenant_id, now=now)
            source.last_synced_at = now
        store_rows = db.execute(_STORES, {"tenant": tenant_id}).all()
    db.commit()
    stores = [str(row.id) for row in store_rows]
    statements = counter.count
    total = dict.fromkeys(("pairs", "stores", "open", "new", "devices", "shelf_open", "shelf_new", "legal_open",
                           "resolved"), 0)
    chunk = settings.POS_COMPARE_STORE_CHUNK
    for start in range(0, len(stores), chunk):
        # 8A-SCALE-2F bod 5 (ADR 8A-SCALE-2F/10): data části prodejen připraví JEDEN čtecí příkaz ve vlastní krátké
        # transakci (běh drží zámek relace). Po vývojovém běhu 8 se zápis a uzavírání rozdílů dělá po pevných dávkách
        # (POS_COMPARE_WRITE_BATCH řádků na transakci): dřív zapsal tentýž příkaz všechny nové rozdíly prodejny
        # (S9: ~340 na prodejnu, 9 transakcí 1,0–1,4 s) a práce v transakci rostla s počtem rozdílů.
        with _StatementCounter(db) as counter:
            # Odhad ceny příkazu (~100 000) přesahuje jit_above_cost: kompilace JIT stála na benchi 200 ms z 315 ms
            # u příkazu, který čte ~2 000 řádků. Jen pro tuto transakci.
            db.execute(text("SET LOCAL jit = off"))
            rows = db.execute(_COMPARE, {**params, "stores": stores[start:start + chunk]}).all()
        db.commit()
        statements += counter.count
        found = [row for row in rows if row.op == "F"]
        pairs, compared_stores, devices = next(row.stats for row in rows if row.op == "S")
        total["pairs"] += pairs
        total["stores"] += compared_stores
        total["devices"] += devices
        total["open"] += sum(1 for row in found if row.kind == "PRICE_PARITY")
        total["shelf_open"] += sum(1 for row in found if row.kind == "SHELF_POS")
        total["legal_open"] += sum(1 for row in found if row.kind in ("UNIT_PRICE", "REFERENCE_PRICE"))
        new, count = _write_differences(db, params, [row for row in found if row.changed])
        total["new"] += new.get("PRICE_PARITY", 0)
        total["shelf_new"] += new.get("SHELF_POS", 0)
        statements += count
        resolved, count = _close_differences(db, params, [row.close_id for row in rows if row.op == "C"])
        total["resolved"] += resolved
        statements += count
    # Uzavření rozdílů prodejen, které se tímto během neporovnávaly (dřív jeden UPDATE přes celý tenant: 2,8 s pod S9).
    with _StatementCounter(db) as counter:
        elsewhere = list(db.execute(_OPEN_ELSEWHERE, {**params, "stores": stores}).scalars())
    db.commit()
    statements += counter.count
    resolved, count = _close_differences(db, params, elsewhere)
    resolved += total["resolved"]
    statements += count
    with _StatementCounter(db) as counter:
        counts: dict = {}
        for row in db.execute(_COUNTS, params):
            counts.setdefault(row.kind, {})[row.category] = row.n
        db.execute(_SUMMARY, params)
        finished = _utcnow()
        run.finished_at, run.status = finished, "DONE"
        run.stores_compared, run.pairs_compared = total["stores"], total["pairs"]
        run.differences_open = total["open"] + total["shelf_open"]
        run.differences_new, run.differences_resolved = total["new"] + total["shelf_new"], resolved
        run.counts = {**counts, "shelf_devices": total["devices"], "legal_fields_open": total["legal_open"],
                      "source": source.kind if source is not None else None, "source_synced": synced}
        run.duration_ms = int((finished - now).total_seconds() * 1000)
        run.statements = statements + counter.count + 1          # + tento UPDATE záznamu běhu
        db.flush()
    db.commit()
    statements += counter.count
    result = {
        "run_id": str(run_id), "tenant_id": str(tenant_id), "stores_compared": total["stores"],
        "pairs_compared": total["pairs"], "differences_open": total["open"] + total["shelf_open"],
        "differences_new": total["new"] + total["shelf_new"], "differences_resolved": resolved, "counts": counts,
        "shelf_devices": total["devices"], "statements": statements, "store_chunks": -(-len(stores) // chunk),
        "source": source.kind if source is not None else None, "source_synced": synced,
    }
    opened, closed = sync_incidents(db, tenant_id, now=now)
    result["incidents_opened"], result["incidents_resolved"] = opened, closed
    logger.info("pos_comparison_run", extra={key: value for key, value in result.items() if key not in ("counts", "source_synced")})
    return result


def _batches(items: list, size: int):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _write_differences(db: Session, params: dict, rows: list) -> tuple[dict, int]:
    """Upsert nalezených rozdílů po dávkách POS_COMPARE_WRITE_BATCH, commit po každé. Vrací (nové podle druhu, příkazy)."""
    new: dict = {}
    statements = 0
    for batch in _batches(rows, settings.POS_COMPARE_WRITE_BATCH):
        values = {
            "store_ids": [str(r.store_id) for r in batch], "kinds": [r.kind for r in batch],
            "categories": [r.category for r in batch],
            "product_ids": [str(r.product_id) if r.product_id is not None else None for r in batch],
            "codes": [r.code for r in batch],
            "device_ids": [str(r.device_id) if r.device_id is not None else None for r in batch],
            "our": [r.our_price for r in batch], "pos": [r.pos_price for r in batch],
            "shelf": [r.shelf_price for r in batch], "diff": [r.difference for r in batch],
            "valid": [r.pos_valid_from for r in batch], "since": [r.mismatch_since for r in batch],
        }
        with _StatementCounter(db) as counter:
            for kind, is_new in db.execute(_UPSERT_BATCH, {**params, **values}):
                if is_new:
                    new[kind] = new.get(kind, 0) + 1
        db.commit()
        statements += counter.count
    return new, statements


def _close_differences(db: Session, params: dict, ids: list) -> tuple[int, int]:
    """Uzavření nenalezených rozdílů po dávkách POS_COMPARE_WRITE_BATCH, commit po každé. Vrací (uzavřeno, příkazy)."""
    resolved = statements = 0
    for batch in _batches([str(i) for i in ids], settings.POS_COMPARE_WRITE_BATCH):
        with _StatementCounter(db) as counter:
            resolved += db.execute(_CLOSE, {**params, "ids": batch}).rowcount
        db.commit()
        statements += counter.count
    return resolved, statements


def _only_pos_scope(source: PosPriceSourceRow | None) -> str:
    """Které rozdíly „jen v pokladně“ se vykazují: ALL (výchozí), UNKNOWN_PRODUCT (jen EAN mimo náš katalog), OFF."""
    scope = str(((source.config if source is not None else None) or {}).get("only_pos", "ALL")).upper()
    return scope if scope in ONLY_POS_SCOPES else "ALL"


def sync_incidents(db: Session, tenant_id: uuid.UUID, *, now: datetime | None = None) -> tuple[int, int]:
    """
    Incident PRICE_MISMATCH na prodejnu (jen LIVE): otevře se při PŘECHODU nejstaršího rozdílu regál ↔ pokladna
    přes práh, sám se uzavře, když žádný takový rozdíl nezbývá. Jeden otevřený incident na prodejnu; opakovaný běh
    nic neduplikuje. Notifikace při otevření a při vyřešení. Dva dotazy + příkazy jen za přechody. Commituje po částech
    POS_INCIDENT_CHUNK prodejen.
    """
    now = now or _utcnow()
    cutoff = now - timedelta(seconds=settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS)
    wanted = {str(row.store_id): row for row in db.execute(_OVER_THRESHOLD, {"tenant": tenant_id, "cutoff": cutoff})}
    active = db.execute(select(SystemEvent).where(
        SystemEvent.tenant_id == tenant_id, SystemEvent.is_resolved.is_(False), SystemEvent.entity_type == STORE_ENTITY,
        SystemEvent.event_type == PRICE_MISMATCH)).scalars().all()
    existing = {event_.entity_id for event_ in active}
    to_open = [(store_id, row) for store_id, row in wanted.items() if store_id not in existing]
    to_close = [event_ for event_ in active if event_.entity_id not in wanted]
    db.commit()
    minutes = int(settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS // 60)
    # 8A-SCALE-2F po běhu 8: otevření i uzavření po POS_INCIDENT_CHUNK prodejnách, commit po každé části (dřív jedna
    # transakce: 150 prodejen přes práh současně = 3,5 s). Opakování je bezpečné: emit_event(dedupe) vrátí otevřený
    # incident a uzavírá se jen nevyřešený.
    for part in _batches(to_open, settings.POS_INCIDENT_CHUNK):
        for store_id, row in part:
            emit_event(
                db, tenant_id=tenant_id, event_type=PRICE_MISMATCH, severity="CRITICAL", entity_type=STORE_ENTITY,
                entity_id=store_id, commit=False, dedupe=True,
                message=f"Ceny na regálu se liší od pokladny déle než {minutes} min ({row.n} cenovek)",
                payload={"shelf_pos_mismatches": row.n, "oldest_mismatch_at": row.oldest.isoformat(),
                         "threshold_seconds": settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS},
            )
        db.commit()
    for part in _batches(to_close, settings.POS_INCIDENT_CHUNK):
        for event_ in part:
            if event_.is_resolved:
                continue
            resolve_event(db, event_, commit=False)
            safe_enqueue(db, event_, kind="RESOLVED")
        db.commit()
    return len(to_open), len(to_close)


def run_all(db: Session, *, now: datetime | None = None) -> dict:
    """Periodický běh (beat): každý aktivní tenant s aktivním zdrojem cen pokladny. Jeden tenant nezastaví ostatní."""
    tenants = db.execute(
        select(PosPriceSourceRow.tenant_id).join(Tenant, Tenant.id == PosPriceSourceRow.tenant_id)
        .where(PosPriceSourceRow.is_active.is_(True), Tenant.is_active.is_(True)).order_by(PosPriceSourceRow.tenant_id)
    ).scalars().all()
    db.rollback()
    result = {"tenants": len(tenants), "runs": 0, "differences_open": 0, "differences_new": 0, "errors": 0}
    for tenant_id in tenants:
        try:
            outcome = run_for_tenant(db, tenant_id, origin="SCHEDULED", now=now)
        except Exception:  # noqa: BLE001
            db.rollback()
            result["errors"] += 1
            logger.exception("pos_comparison_failed", extra={"tenant_id": str(tenant_id)})
            continue
        if "skipped" not in outcome:
            result["runs"] += 1
            result["differences_open"] += outcome["differences_open"]
            result["differences_new"] += outcome["differences_new"]
    return result


def apply_retention(db: Session, *, now: datetime | None = None, batch: int = 5000, max_batches: int = 20) -> dict:
    """Retence: vyřešené rozdíly a běhy starší než POS_COMPARE_RETENTION_DAYS a ceny pokladny nahrazené novější
    cenou před více než POS_PRICE_RETENTION_DAYS. Po dávkách, commit na dávku. Otevřený rozdíl se nikdy nemaže."""
    now = now or _utcnow()
    cutoff = now - timedelta(days=settings.POS_COMPARE_RETENTION_DAYS)
    price_cutoff = now - timedelta(days=settings.POS_PRICE_RETENTION_DAYS)
    statements = {
        "differences": ("DELETE FROM pos_price_differences WHERE id IN (SELECT id FROM pos_price_differences "
                        "WHERE resolved_at IS NOT NULL AND resolved_at < :cutoff LIMIT :batch)", cutoff),
        "runs": ("DELETE FROM pos_comparison_runs WHERE id IN (SELECT id FROM pos_comparison_runs "
                 "WHERE started_at < :cutoff LIMIT :batch)", cutoff),
        "imports": ("DELETE FROM pos_price_imports WHERE id IN (SELECT id FROM pos_price_imports "
                    "WHERE created_at < :cutoff LIMIT :batch)", cutoff),
        # Cena je "nahrazená", když pro stejný klíč existuje novější řádek, který sám začal platit před mezí.
        "prices": ("DELETE FROM pos_prices WHERE id IN (SELECT pp.id FROM pos_prices pp WHERE pp.created_at < :cutoff "
                   "AND EXISTS (SELECT 1 FROM pos_prices n WHERE n.tenant_id = pp.tenant_id AND n.store_id = pp.store_id "
                   "AND n.product_code = pp.product_code AND n.valid_from > pp.valid_from AND n.valid_from < :cutoff) "
                   "LIMIT :batch)", price_cutoff),
    }
    report = {}
    for name, (sql, limit) in statements.items():
        deleted = 0
        for _ in range(max_batches):
            count = db.execute(text(sql), {"cutoff": limit, "batch": batch}).rowcount
            db.commit()
            deleted += count
            if count < batch:
                break
        report[name] = deleted
    return report
