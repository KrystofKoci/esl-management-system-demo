"""
8A-SCALE-2F — opravy nálezů z 250 000 (SCALE-REPORT §10.6, N1–N6).

  §2 dispatcher   kandidátní sonda podřady (ověření / odeslání) je rozsah indexu; kandidáti se čtou bez zámku, řádky
                  zamyká až převzetí (SKIP LOCKED + nové ověření) — executor nikdy nečeká na čtení fronty
  §1 souhrny      čítače čekání korelovaně (cena nezávisí na délce front), části podle počtu zařízení
  §N2 poll        plán průchodu po částech prodejen se stejným pořadím
  §5 POS          import proudem po dávkách, limit tenantu, plný soubor 250 000 řádků
"""
import io
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select, text

from app.core.config import settings
from app.db.session import SessionLocal
from app.models.esl import ESLDevice
from app.services import gateway_poll, hardware_dispatcher, pos_price_source, store_summary_service
from app.services.esl_update_service import create_update_job
from perf.dispatcher import seed_operations
from test_8a2b7_dispatcher import _SEEDED, _clean_dispatch_state, seed_topology, site  # noqa: F401 — úklid globálního stavu dispatcheru


@pytest.fixture(autouse=True)
def _cleanup_2f(_clean_dispatch_state):  # noqa: F811
    """Před společným úklidem (purge) smaže, co purge nezná: položky a joby, uživatele a role syntetických tenantů."""
    yield
    tenants = list(_SEEDED)
    if not tenants:
        return
    with SessionLocal() as session:
        for statement in (
            "DELETE FROM esl_update_job_items WHERE tenant_id = ANY(:t)", "DELETE FROM esl_update_jobs WHERE tenant_id = ANY(:t)",
            "DELETE FROM user_stores WHERE user_id IN (SELECT id FROM users WHERE tenant_id = ANY(:t))",
            "DELETE FROM refresh_sessions WHERE user_id IN (SELECT id FROM users WHERE tenant_id = ANY(:t))",
            "DELETE FROM mfa_backup_codes WHERE user_id IN (SELECT id FROM users WHERE tenant_id = ANY(:t))",
            "DELETE FROM api_keys WHERE tenant_id = ANY(:t)",
            "DELETE FROM audit_logs WHERE tenant_id = ANY(:t)", "DELETE FROM users WHERE tenant_id = ANY(:t)",
            "DELETE FROM role_permissions WHERE role_id IN (SELECT id FROM roles WHERE tenant_id = ANY(:t))",
            "DELETE FROM roles WHERE tenant_id = ANY(:t)",
        ):
            try:
                session.execute(text("SAVEPOINT c"))
                session.execute(text(statement), {"t": tenants})
                session.execute(text("RELEASE SAVEPOINT c"))
            except Exception:  # noqa: BLE001 — tabulka v tomto schématu chybí / jiný název: další příkaz
                session.execute(text("ROLLBACK TO SAVEPOINT c"))
        session.commit()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _explain(db, statement, params: dict) -> dict:
    """EXPLAIN (ANALYZE, BUFFERS) textového příkazu se stejnými typy parametrů -> kořen plánu (JSON)."""
    explain = text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement.text).bindparams(*statement._bindparams.values())
    return db.execute(explain, params).scalar()[0]["Plan"]


def _nodes(plan: dict):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


# ================================================================================ §2 DISPATCHER (N3, N4)

def _candidates_params(topology, gateway, *, verify: bool, k: int = 5) -> dict:
    return {"lanes": [gateway], "priorities": [20], "verifies": [verify], "now": _now(), "k": k,
            "g": topology.provider_id, "busy_devices": []}


@pytest.mark.parametrize("queued", [300, 1200])
def test_verify_probe_of_a_lane_without_verifications_reads_nothing(db, queued):
    """N3: sonda ověření v řadě, kde čekají jen odeslání, je prázdný rozsah indexu — dřív prošla všech `queued`
    splatných operací řady s čtením heapu (tick rostl s frontou: 100 000 -> 250 000 = 2,5×)."""
    topology = seed_topology(db, stores=1, gateways_per_store=1, prefix="test-2f-")
    gateway = topology.gateway_ids[0]
    seed_operations(db, topology, per_gateway=queued)
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    verify = _explain(db, hardware_dispatcher._CANDIDATES, _candidates_params(topology, gateway, verify=True))
    send = _explain(db, hardware_dispatcher._CANDIDATES, _candidates_params(topology, gateway, verify=False))
    db.rollback()
    scans = [node for node in _nodes(verify) if node["Node Type"] == "Index Scan"]
    assert scans and all(node["Index Name"] == "ix_hardware_operations_dispatch" for node in scans)
    assert all("p.verify" in node.get("Index Cond", "") for node in scans), scans
    assert sum(node.get("Rows Removed by Filter", 0) for node in _nodes(verify)) == 0
    assert not any(node["Node Type"] == "Sort" for node in _nodes(send))          # pořadí dává index (LIMIT bez třídění)
    assert verify["Actual Rows"] == 0 and send["Actual Rows"] == 5
    assert verify["Shared Hit Blocks"] + verify.get("Shared Read Blocks", 0) <= 5    # nezávisí na délce fronty řady


def test_candidates_are_read_without_row_locks(db):
    """N4: přečtení kandidátů nezamyká — executor může operaci zamknout hned (dřív čekal až 2,9 s)."""
    topology = seed_topology(db, stores=1, gateways_per_store=1, prefix="test-2f-")
    ids = seed_operations(db, topology, per_gateway=3)
    rows = db.execute(hardware_dispatcher._CANDIDATES, _candidates_params(topology, topology.gateway_ids[0], verify=False)).all()
    assert {row.id for row in rows} == set(ids)
    with SessionLocal() as other:                       # transakce dispatcheru (db) je pořád otevřená
        other.execute(text("SET LOCAL lock_timeout = '200ms'"))
        locked = other.execute(text("SELECT id FROM hardware_operations WHERE id = ANY(:ids) FOR UPDATE NOWAIT"),
                               {"ids": ids}).all()
        assert len(locked) == 3
        other.rollback()
    db.rollback()


def test_claim_skips_rows_held_by_others_and_rechecks_eligibility(db):
    """Převzetí zamyká až teď: řádek, který drží executor, přeskočí (nečeká), a operaci, kterou mezitím převzal jiný
    (lease), nepřevezme. Vrací jen skutečně převzaté."""
    topology = seed_topology(db, stores=1, gateways_per_store=1, prefix="test-2f-")
    held, taken, free = seed_operations(db, topology, per_gateway=3)
    now = _now()
    db.execute(text("UPDATE hardware_operations SET lease_token = :t, lease_owner = 'x', lease_expires_at = :e WHERE id = :id"),
               {"t": uuid.uuid4(), "e": now + timedelta(seconds=60), "id": taken})
    db.commit()
    with SessionLocal() as executor:
        executor.execute(text("SELECT id FROM hardware_operations WHERE id = :id FOR UPDATE"), {"id": held})
        started = time.monotonic()
        claimed = {row[0] for row in db.execute(hardware_dispatcher._CLAIM, {
            "ids": [held, taken, free], "tokens": [uuid.uuid4() for _ in range(3)], "owner": "test", "now": now,
            "expires": now + timedelta(seconds=60)})}
        assert time.monotonic() - started < 1.0
        executor.rollback()
    db.rollback()
    assert claimed == {free}


@pytest.mark.parametrize("now_shift", [timedelta(0), timedelta(days=-3650)])
def test_claim_probes_each_operation_by_primary_key(db, now_shift):
    """Převzetí čte jen převzímané řádky (sonda klíče na ID), ne všechny splatné operace: spojení pole s tabulkou jako
    celkem vedl planner podle zastaralé statistiky přes ix_hardware_operations_due (vývojový běh S1: ~12 ms na převzetí).
    Ani odhad „podle statistiky není nic splatné“ (`now` před všemi termíny) planner nesmí svést k průchodu
    ix_hardware_operations_dispatch s filtrem na ID (vývojový běh 2F, S9: převzetí 1–2 s pod zámkem rozpočtů)."""
    topology = seed_topology(db, stores=1, gateways_per_store=1, prefix="test-2f-")
    ids = seed_operations(db, topology, per_gateway=800)
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    now = _now() + now_shift
    plan = _explain(db, hardware_dispatcher._CLAIM, {"ids": ids[:50], "tokens": [uuid.uuid4() for _ in range(50)],
                                                     "owner": "test", "now": now, "expires": now + timedelta(seconds=60)})
    db.rollback()
    # zamykací část (LockRows): jedna sonda klíče na převzímané ID, nikdy průchod splatnými operacemi
    locking = [node for lock in _nodes(plan) if lock["Node Type"] == "LockRows" for node in _nodes(lock)
               if node.get("Relation Name") == "hardware_operations"]
    assert locking and all(node.get("Index Name") != "ix_hardware_operations_due" for node in locking), locking
    assert all("(id = " in (node.get("Index Cond") or "") for node in locking), locking
    assert max(node["Actual Rows"] for node in locking) <= 1 and sum(node["Actual Loops"] for node in locking) == 50


def test_tick_does_not_wait_for_an_operation_held_by_an_executor(db):
    topology = seed_topology(db, stores=1, gateways_per_store=1, prefix="test-2f-")
    ids = seed_operations(db, topology, per_gateway=4)
    released: list = []
    with SessionLocal() as executor:
        executor.execute(text("SELECT id FROM hardware_operations WHERE id = :id FOR UPDATE"), {"id": ids[0]})
        started = time.monotonic()
        result = hardware_dispatcher.dispatch_tick(db, lambda operation_id, token: released.append(operation_id))
        elapsed = time.monotonic() - started
        executor.rollback()
    assert elapsed < 1.5, elapsed
    assert ids[0] not in released and set(ids[1:]) <= set(released), (result.as_dict(), released)


# ================================================================================ §1 SOUHRNY PRODEJEN (N1)

def test_summary_parts_respect_store_and_device_budgets():
    stores = [("a", 4000), ("b", 900), ("c", 200), ("d", 7000), ("e", 0), ("f", None), ("g", 10), ("h", 0), ("i", 1)]
    parts = store_summary_service.summary_parts(stores, max_stores=3, max_devices=5000)
    # prodejna nad limitem i prodejna bez známého počtu (None) jde sama
    assert parts == [["a", "b"], ["c"], ["d"], ["e"], ["f"], ["g", "h", "i"]]
    assert [s for part in parts for s in part] == [s for s, _ in stores]
    assert store_summary_service.summary_parts([], max_stores=5, max_devices=10) == []


def _pending_world(db, *, pending: int, retry_wait: int):
    topology = seed_topology(db, stores=2, gateways_per_store=1, prefix="test-2f-")
    seed_operations(db, topology, per_gateway=retry_wait, status="RETRY_WAIT", due=_now() + timedelta(minutes=5))
    devices = [row[0] for row in db.execute(
        select(ESLDevice.id).where(ESLDevice.tenant_id == topology.tenant_id).order_by(ESLDevice.id))]
    extra = seed_operations(db, topology, per_gateway=pending // 2)
    devices += [row[0] for row in db.execute(text("SELECT device_id FROM hardware_operations WHERE id = ANY(:ids)"),
                                             {"ids": extra})]
    create_update_job(db, tenant_id=topology.tenant_id, device_ids=devices[:pending], requested_by=None, reason="TEST")
    db.execute(text("ANALYZE esl_update_job_items; ANALYZE hardware_operations; ANALYZE esl_devices"))
    db.commit()
    return topology


def test_correlated_wait_counters_equal_the_canonical_definitions(db):
    """`in_backoff` / `has_pending_update` vrací přesně tatáž zařízení jako `id IN backoff_device_ids()` /
    `id IN pending_update_device_ids(now)` (seznam ESL i souhrn tak dál sčítají totéž)."""
    topology = _pending_world(db, pending=30, retry_wait=7)
    now = _now()
    scoped = ESLDevice.tenant_id == topology.tenant_id
    row = db.execute(select(
        func.count().filter(store_summary_service.in_backoff()),
        func.count().filter(ESLDevice.id.in_(store_summary_service.backoff_device_ids())),
        func.count().filter(store_summary_service.has_pending_update(now)),
        func.count().filter(ESLDevice.id.in_(store_summary_service.pending_update_device_ids(now))),
    ).where(scoped)).one()
    db.rollback()
    assert row[0] == row[1] == 14 and row[2] == row[3] == 30, row


def test_backoff_probe_uses_its_own_index_even_with_stale_statistics(db):
    """Bod 4 (SCALE-2F-PROGRESS): ANALYZE proběhl, když nic nečekalo; pak přibudou čekající operace. Statistiky
    sloupce status znají jen CONFIRMED / FAILED, planner odhadne 1 řádek u každého částečného indexu a dřív sondu
    `in_backoff` vedl celým ix_hardware_operations_fair s device_id jen ve Filter (na bench DB 42,7 s na část).
    Predikát indexu ix_hardware_operations_backoff_device je výraz, ze kterého predikát _fair neplyne: jiný
    částečný index pro sondu použít nejde a čte se vždy podle device_id. Tabulka v testu má pár stránek, sekvenční
    čtení by planner zvolil oprávněně, proto je vypnuté: test ověřuje, KTERÝ index sonda může použít."""
    topology = seed_topology(db, stores=2, gateways_per_store=1, prefix="test-2f-")
    db.execute(text("ANALYZE hardware_operations"))                     # v transakci; zatím bez čekajících operací
    seed_operations(db, topology, per_gateway=40)                                                          # QUEUED
    seed_operations(db, topology, per_gateway=3, status="RETRY_WAIT", due=_now() + timedelta(minutes=5))
    probe = select(func.count().filter(store_summary_service.in_backoff())).where(
        ESLDevice.store_id.in_(topology.store_ids))
    sql = str(probe.compile(dialect=db.get_bind().dialect, compile_kwargs={"literal_binds": True}))
    db.execute(text("SET LOCAL enable_seqscan = off"))
    plan = db.execute(text("EXPLAIN (FORMAT JSON) " + sql)).scalar()[0]["Plan"]
    db.execute(text("RESET enable_seqscan"))
    counted = db.execute(select(
        func.count().filter(store_summary_service.in_backoff()),
        func.count().filter(ESLDevice.id.in_(store_summary_service.backoff_device_ids())),
    ).where(ESLDevice.tenant_id == topology.tenant_id)).one()
    db.rollback()
    probes = [node for node in _nodes(plan) if node.get("Relation Name") == "hardware_operations"]
    assert probes and all(node.get("Index Name") == "ix_hardware_operations_backoff_device" for node in probes), probes
    assert all("device_id" in node.get("Index Cond", "") for node in probes), probes
    assert counted[0] == counted[1] == 6, counted


@pytest.mark.parametrize("pending", [400, 3000])
def test_summary_part_never_repeats_a_full_scan_per_device(db, pending):
    """N1: s mnoha čekajícími položkami a malou pamětí na hash (stav prvního doručení na 250 000) dřív PostgreSQL
    četl esl_update_job_items celou znovu pro každé zařízení části (SubPlan bez hashe). Teď smí planner volit jen mezi
    jedním hashovaným čtením na část (vejde-li se do paměti) a sondou indexu na zařízení — plný sken se nikdy
    neopakuje. Při 3 000 položkách a 64 kB se hash nevejde: sonda indexu podle esl_device_id."""
    topology = _pending_world(db, pending=pending, retry_wait=3)
    statement = store_summary_service._recompute_statement(_now(), topology.store_ids)
    sql = str(statement.compile(dialect=db.get_bind().dialect, compile_kwargs={"literal_binds": True}))
    db.execute(text("SET LOCAL work_mem = '64kB'"))
    db.execute(text("SET LOCAL hash_mem_multiplier = 1"))      # 3 000 položek (~120 kB) se do hashe prokazatelně nevejde
    plan = db.execute(text("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)).scalar()[0]["Plan"]
    db.rollback()
    nodes = list(_nodes(plan))
    repeated = [(node.get("Relation Name"), node["Actual Loops"]) for node in nodes
                if node["Node Type"] in ("Seq Scan", "Bitmap Heap Scan") and node["Actual Loops"] > 1]
    assert not repeated, repeated
    if pending >= 3000:
        probes = [node for node in nodes if node.get("Relation Name") == "esl_update_job_items"]
        assert probes and all("esl_device_id" in node.get("Index Cond", "") for node in probes), probes
        # jen aktivní položky (částečný index), ne celá historie zařízení s čtením heapu (vývojový běh 2F)
        assert all(node.get("Index Name") == "ix_esl_update_job_items_actionable" for node in probes), probes


def test_recompute_counts_match_after_chunking_by_devices(db, monkeypatch):
    topology = _pending_world(db, pending=20, retry_wait=4)
    monkeypatch.setattr(settings, "STORE_SUMMARY_CHUNK_DEVICES", 1)       # každá prodejna = vlastní část
    store_summary_service.recompute(db)
    store_summary_service.recompute(db)                                   # druhý průchod už zná počty zařízení
    rows = {row.store_id: row for row in db.query(store_summary_service.Summary).filter(
        store_summary_service.Summary.tenant_id == topology.tenant_id)}
    totals = dict(db.execute(select(ESLDevice.store_id, func.count()).where(ESLDevice.tenant_id == topology.tenant_id)
                             .group_by(ESLDevice.store_id)).all())
    db.rollback()
    assert {store: row.device_total for store, row in rows.items()} == totals
    assert sum(row.device_pending_update for row in rows.values()) == 20
    assert sum(row.device_backoff for row in rows.values()) == 8


@pytest.mark.parametrize("read_devices", [1, 3, 100000])
def test_device_counters_read_in_parts_equal_the_whole_aggregate(db, monkeypatch, read_devices):
    """Čítače zařízení spočtené předem po rozsazích produktu (+ zařízení bez produktu) se rovnají agregaci celé části
    a souhrn zapsaný z nich je stejný jako souhrn z jednoho příkazu (8A-SCALE-2F)."""
    topology = _pending_world(db, pending=20, retry_wait=4)
    db.execute(text("UPDATE esl_devices SET assigned_product_id = NULL WHERE id IN "
                    "(SELECT id FROM esl_devices WHERE tenant_id = :t ORDER BY id LIMIT 2)"), {"t": topology.tenant_id})
    db.commit()
    monkeypatch.setattr(settings, "STORE_SUMMARY_READ_DEVICES", read_devices)
    now = _now()
    whole = {(row["tenant_id"], row["store_id"]): dict(row) for row in db.execute(
        store_summary_service._device_select(now, ESLDevice.store_id.in_(topology.store_ids))).mappings()}
    db.rollback()
    parts = {(row["tenant_id"], row["store_id"]): row for row in store_summary_service.device_counters(
        db, now, topology.store_ids, devices=sum(row["device_total"] for row in whole.values()))}
    assert parts == whole and len(whole) == len(topology.store_ids)

    summary = store_summary_service.Summary
    skip = {"computed_at", "compute_duration_ms", "updated_at", "created_at", "id"}
    names = [name for name in summary.__table__.columns.keys() if name not in skip]

    def written(statement):
        db.execute(statement)
        found = sorted(tuple(str(getattr(row, name)) for name in names) for row in db.execute(
            select(summary).where(summary.tenant_id == topology.tenant_id)).scalars())
        db.rollback()
        return found

    single = written(store_summary_service._recompute_statement(now, topology.store_ids))
    assert written(store_summary_service._recompute_statement(now, topology.store_ids, list(parts.values()))) == single
    assert written(store_summary_service._recompute_statement(now, topology.store_ids, [])) != single   # žádná zařízení


def test_summary_write_transaction_does_not_read_devices(db):
    """Transakce zápisu části (zámek + upsert) nečte esl_devices — čítače zařízení dostane hotové."""
    topology = _pending_world(db, pending=5, retry_wait=1)
    now = _now()
    rows = store_summary_service.device_counters(db, now, topology.store_ids, devices=10)
    statement = store_summary_service._recompute_statement(now, topology.store_ids, rows)
    sql = str(statement.compile(dialect=db.get_bind().dialect, compile_kwargs={"literal_binds": True}))
    plan = db.execute(text("EXPLAIN (FORMAT JSON) " + sql)).scalar()[0]["Plan"]
    db.rollback()
    assert not [node for node in _nodes(plan) if node.get("Relation Name") == "esl_devices"]


def test_summary_upsert_is_compiled_before_the_lock_and_writes_the_same_rows(db, monkeypatch):
    """PostgreSQL `INSERT … ON CONFLICT` SQLAlchemy nekešuje — upsert části se proto kompiluje předem (`_precompiled`)
    mimo transakci (vývojový běh 2F: kompilace pod zámkem 200–275 ms) a zapíše přesně tytéž řádky jako příkaz sám."""
    from sqlalchemy.sql.elements import TextClause

    topology = _pending_world(db, pending=20, retry_wait=4)
    now = _now()
    summary = store_summary_service.Summary
    skip = {"computed_at", "compute_duration_ms", "updated_at", "created_at", "id"}
    columns = [name for name in summary.__table__.columns.keys() if name not in skip]

    def rows():
        found = db.execute(select(summary).where(summary.tenant_id == topology.tenant_id)).scalars()
        return sorted((tuple(str(getattr(row, name)) for name in columns) for row in found))

    statement = store_summary_service._recompute_statement(now, topology.store_ids)
    db.execute(statement)
    expected = rows()
    db.rollback()
    precompiled = store_summary_service._precompiled(statement, db.get_bind().dialect)
    assert isinstance(precompiled, TextClause)
    db.execute(precompiled)
    assert rows() == expected and len(expected) == len(topology.store_ids)
    db.rollback()

    real = store_summary_service._precompiled
    open_at_compile: list = []

    def _compile(statement, dialect):
        open_at_compile.append(db.in_transaction())
        return real(statement, dialect)

    monkeypatch.setattr(store_summary_service, "_precompiled", _compile)
    result = store_summary_service.recompute(db)
    assert "skipped" not in result and open_at_compile and not any(open_at_compile)


# ================================================================================ N2 RECONCILE PROMOCÍ — čtení části

def test_promotion_read_starts_from_the_chunk_devices_by_primary_key(db, site):  # noqa: F811
    """Čtení fáze 1 `reconcile_promotion_prices` pro část zařízení jde nejdřív podle PK (materializované CTE) — dřív
    planner vedl dotaz od promovaných produktů přes všechna jejich zařízení a ID filtroval v heapu (vývojový běh 2F, S2:
    ~28 000 bufferů a 1,1–1,5 s na 500 zařízení)."""
    from decimal import Decimal

    from sqlalchemy import event

    from app.db.session import engine
    from app.models.product import Promotion
    from app.services.esl_update_service import reconcile_promotion_prices

    now = _now()
    db.add(Promotion(tenant_id=site.tenant.id, product_id=site.product.id, promo_price=Decimal("1.00"),
                     starts_at=now - timedelta(hours=1), ends_at=now + timedelta(hours=1), is_active=True))
    db.commit()
    device_ids = [row[0] for row in db.execute(text("SELECT id FROM esl_devices WHERE assigned_product_id = :p"),
                                                 {"p": site.product.id})]
    db.rollback()
    assert device_ids
    captured: list = []

    def _capture(_conn, _cursor, statement, parameters, *_args):
        if "candidate_devices" in statement:
            captured.append((statement, parameters))

    event.listen(engine, "before_cursor_execute", _capture)
    try:
        reconcile_promotion_prices(db, now=now, tenant_id=site.tenant.id, device_ids=device_ids)
    finally:
        event.remove(engine, "before_cursor_execute", _capture)
        db.rollback()
    assert captured and "MATERIALIZED" in captured[0][0]
    with engine.connect() as conn:
        plan = conn.exec_driver_sql("EXPLAIN (FORMAT JSON) " + captured[0][0], captured[0][1]).scalar()[0]["Plan"]
        conn.rollback()
    ctes = [node for node in _nodes(plan) if node.get("Subplan Name") == "CTE candidate_devices"]
    assert len(ctes) == 1, plan
    inside = {id(node) for node in _nodes(ctes[0])}
    # zařízení se čtou jednou, v CTE (filtr ID části), nikdy mimo něj ani přes index produktů
    devices_outside = [node for node in _nodes(plan) if id(node) not in inside
                       and (node.get("Relation Name") == "esl_devices" or "esl_devices" in node.get("Index Name", ""))]
    assert not devices_outside, devices_outside
    assert not any("assigned_product" in node.get("Index Name", "") for node in _nodes(ctes[0])), ctes[0]


# ================================================================================ N2 POLL — plán po částech

_SINGLE_PLAN = text("""
SELECT d.tenant_id, d.provider_connection_id, d.store_id, d.gateway_id, count(*) AS devices
FROM esl_devices d JOIN tenants t ON t.id = d.tenant_id AND t.is_active
WHERE d.lifecycle_status <> 'RETIRED'
GROUP BY 1, 2, 3, 4
ORDER BY md5(COALESCE(d.gateway_id::text, d.tenant_id::text)), 1, 2, 3
""")


def test_poll_plan_by_store_parts_equals_the_single_query(db, monkeypatch):
    topology = seed_topology(db, stores=23, gateways_per_store=2, prefix="test-2f-")
    seed_operations(db, topology, per_gateway=3)
    stores = topology.store_ids[:3]
    db.execute(text("UPDATE esl_devices SET gateway_id = NULL WHERE store_id = ANY(:s)"), {"s": stores[:2]})
    db.execute(text("UPDATE esl_devices SET store_id = NULL, gateway_id = NULL WHERE store_id = :s"), {"s": stores[2]})
    db.commit()
    expected = [gateway_poll.PollGroup(*row) for row in db.execute(_SINGLE_PLAN)]
    db.rollback()
    statements: list = []
    monkeypatch.setattr(gateway_poll, "_PLAN_STORES_CHUNK", 4)
    original = db.execute

    def counting(statement, *args, **kwargs):
        statements.append(statement)
        return original(statement, *args, **kwargs)

    monkeypatch.setattr(db, "execute", counting)
    assert gateway_poll.plan(db) == expected
    monkeypatch.undo()
    assert len(statements) >= 3 and not db.in_transaction()


# ================================================================================ §5 POS IMPORT (N6)

def _pos_tenant(db, stores: int):
    topology = seed_topology(db, stores=stores, gateways_per_store=1, prefix="test-2f-")
    db.execute(text("UPDATE stores SET external_id = 'P2F-' || substr(id::text, 1, 8) WHERE tenant_id = :t"),
               {"t": topology.tenant_id})
    db.commit()
    externals = [row[0] for row in db.execute(text("SELECT external_id FROM stores WHERE tenant_id = :t ORDER BY id"),
                                              {"t": topology.tenant_id})]
    return topology, externals


def _cleanup_pos(db, tenant_id) -> None:
    db.rollback()
    for table in ("pos_price_differences", "pos_prices", "pos_price_imports", "pos_comparison_runs", "pos_price_sources"):
        db.execute(text(f"DELETE FROM {table} WHERE tenant_id = :t"), {"t": tenant_id})
    db.commit()


def _network_csv(externals, products: int) -> bytes:
    lines = ["store_external_id;ean;price;valid_from"]
    lines += [f"{store};{8590000000000 + product};{10 + product % 90}.90;2026-10-18T06:00:00Z"
              for store in externals for product in range(products)]
    return ("\n".join(lines) + "\n").encode()


class _RssPeak(threading.Thread):
    """Nejvyšší RSS procesu během bloku (vzorek po 50 ms z /proc/self/statm) — bez režie tracemalloc."""

    def __init__(self):
        super().__init__(daemon=True)
        from app.core.celery_observability import _rss_kib
        self.read, self.stop, self.peak = _rss_kib, threading.Event(), 0
        self.start_kib = self.read() or 0

    def run(self):
        while not self.stop.is_set():
            self.peak = max(self.peak, self.read() or 0)
            self.stop.wait(0.05)

    def growth_mib(self) -> float:
        self.stop.set()
        self.join()
        return (max(self.peak, self.read() or 0) - self.start_kib) / 1024


def test_whole_network_file_of_250000_rows_imports_with_constant_memory(db):
    """N6: export celé sítě (150 prodejen × 1 667 produktů = 250 050 řádků, ~15 MB) jedním souborem. Import čte soubor
    proudem po dávkách: paměť procesu během importu roste jen o dávku, ne o soubor (dřív celý soubor dvakrát + všechny
    řádky jako n-tice a slovníky = stovky MB)."""
    topology, externals = _pos_tenant(db, 150)
    try:
        data = _network_csv(externals, 1667)
        assert len(data) > settings.POS_IMPORT_MAX_BYTES                 # větší než dosavadní limit (10 MB)
        pos_price_source.configure_source(db, topology.tenant_id, pos_price_source.KIND_CSV, {"max_import_bytes": 50_000_000})
        stream = io.BytesIO(data)
        sampler = _RssPeak()
        sampler.start()
        summary = pos_price_source.import_csv(db, topology.tenant_id, stream)
        growth = sampler.growth_mib()
        assert (summary["rows_total"], summary["rows_inserted"], summary["rows_rejected"]) == (250_050, 250_050, 0)
        assert db.execute(text("SELECT count(*) FROM pos_prices WHERE tenant_id = :t"), {"t": topology.tenant_id}).scalar() == 250_050
        assert sampler.start_kib == 0 or growth < 60, growth             # soubor sám má ~15 MB
    finally:
        _cleanup_pos(db, topology.tenant_id)


def test_import_limit_is_per_tenant_with_a_safe_default_and_a_clear_error(db, monkeypatch):
    topology, externals = _pos_tenant(db, 1)
    try:
        assert pos_price_source.import_limit(db, topology.tenant_id) == settings.POS_IMPORT_MAX_BYTES
        monkeypatch.setattr(settings, "POS_IMPORT_MAX_BYTES", 1_000)
        body = _network_csv(externals, 40)
        with pytest.raises(pos_price_source.PosSourceError, match="limit importu tenantu je"):
            pos_price_source.import_csv(db, topology.tenant_id, body)
        for wrong in (999, "5000000", True, settings.POS_IMPORT_MAX_BYTES_CEILING + 1):
            with pytest.raises(pos_price_source.PosSourceError, match="max_import_bytes"):
                pos_price_source.configure_source(db, topology.tenant_id, "CSV", {"max_import_bytes": wrong})
        pos_price_source.configure_source(db, topology.tenant_id, "CSV", {"max_import_bytes": 2_000_000})
        assert pos_price_source.import_limit(db, topology.tenant_id) == 2_000_000
        assert pos_price_source.import_csv(db, topology.tenant_id, body)["rows_inserted"] == 40
    finally:
        _cleanup_pos(db, topology.tenant_id)


def test_rejected_unknown_store_reports_the_real_file_line(db):
    topology, externals = _pos_tenant(db, 1)
    try:
        body = (f"store_external_id;ean;price;valid_from\n\n{externals[0]};1;abc;\nNEZNAMA;2;1.00;\n"
                f"{externals[0]};3;1.00;\n").encode()
        summary = pos_price_source.import_csv(db, topology.tenant_id, body)
        assert [error["line"] for error in summary["errors"]] == [3, 4] and summary["rows_inserted"] == 1
    finally:
        _cleanup_pos(db, topology.tenant_id)


def test_api_streams_the_upload_and_answers_413_over_the_tenant_limit(db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.main import app
    from app.models.auth import RoleName
    from app.models.tenant import Tenant
    from test_recovery_2 import _auth, _user

    topology, externals = _pos_tenant(db, 2)
    client = TestClient(app, raise_server_exceptions=False)
    try:
        admin = _auth(_user(db, db.get(Tenant, topology.tenant_id), RoleName.TENANT_ADMIN))
        body = _network_csv(externals, 300)
        monkeypatch.setattr(settings, "POS_IMPORT_MAX_BYTES", len(body) - 1)
        refused = client.post("/api/pos/prices/import", headers=admin, content=body)
        assert refused.status_code == 413 and "limit importu tenantu" in refused.json()["detail"], refused.text

        def chunks():                                   # bez Content-Length: limit hlídá čtení proudu
            for start in range(0, len(body), 4096):
                yield body[start:start + 4096]

        assert client.post("/api/pos/prices/import", headers=admin, content=chunks()).status_code == 413
        assert client.put("/api/pos/source", headers=admin,
                          json={"kind": "CSV", "config": {"max_import_bytes": 5_000_000}}).status_code == 200
        accepted = client.post("/api/pos/prices/import", headers=admin, content=chunks())
        assert accepted.status_code == 200 and accepted.json()["rows_inserted"] == 600, accepted.text
        # Obecný limit těla API (vývojový běh 2F: 5 MB odmítl soubor celé sítě dřív, než rozhodl limit tenantu) na import
        # neplatí — s hlavičkou i proudem; ostatní endpointy ho mají dál.
        monkeypatch.setattr(settings, "MAX_REQUEST_BODY_BYTES", 1024)
        assert len(body) > 1024
        assert client.post("/api/pos/prices/import", headers=admin, content=body).status_code == 200
        assert client.post("/api/pos/prices/import", headers=admin, content=chunks()).status_code == 200
        assert client.put("/api/pos/source", headers=admin,
                          json={"kind": "CSV", "config": {"max_import_bytes": 5_000_000, "pad": "x" * 2000}}).status_code == 413
    finally:
        _cleanup_pos(db, topology.tenant_id)


# ================================================================================ §4 PAMĚŤ (N5)

def test_periodic_task_log_carries_process_rss(monkeypatch):
    from app.core import celery_observability as obs

    assert isinstance(obs._rss_kib(), (int, type(None)))
    records = []
    monkeypatch.setattr(obs.logger, "log", lambda level, message, extra=None: records.append((message, extra)))
    monkeypatch.setattr(obs, "_is_beat_task", lambda task: True)
    monkeypatch.setattr(obs, "_record", lambda *args, **kwargs: None)
    task = type("T", (), {"name": "app.worker.recompute_store_summaries", "request": type("R", (), {"hostname": "h"})()})()
    obs.on_task_prerun(task_id="t-2f", task=task)
    obs.on_task_postrun(task_id="t-2f", task=task, retval={"rows": 1}, state="SUCCESS")
    message, extra = records[-1]
    assert message == "periodic_task_finished" and {"pid", "rss_kib", "rss_delta_kib"} <= set(extra)


def test_poll_wave_threads_are_attributed_to_the_poll_task():
    from app.core import sql_gap_trace

    assert sql_gap_trace._task_name() is None
    with sql_gap_trace.task_context(gateway_poll.POLL_TASK):
        assert sql_gap_trace._task_name() == "app.worker.poll_device_states"
    assert sql_gap_trace._task_name() is None


def test_inert_read_runs_outside_a_transaction_and_restores_the_connection(db):
    from app.db.session import engine

    connection = engine.connect()
    session = SessionLocal(bind=connection)
    try:
        default = connection.default_isolation_level
        rows = gateway_poll._read_outside_transaction(session, text("SELECT 1"), {})
        assert rows == [(1,)] and not connection.in_transaction()
        assert connection.get_isolation_level() == default
        # další zápis jde zase v transakci: po rollbacku nic nezůstane
        tag = f"2f-{uuid.uuid4().hex[:8]}"
        session.execute(text("CREATE TEMP TABLE IF NOT EXISTS t2f (v text)"))
        session.commit()
        session.execute(text("INSERT INTO t2f VALUES (:v)"), {"v": tag})
        session.rollback()
        assert session.execute(text("SELECT count(*) FROM t2f WHERE v = :v"), {"v": tag}).scalar() == 0
        session.rollback()
    finally:
        session.close()
        connection.close()
