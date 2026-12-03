"""
8A-SCALE-1G — poll po bránách, periodické úlohy, retence, paměť simulátoru.

Sekce 1 (poll): jedno hromadné čtení na gateway, konstantní SQL na gateway, žádná transakce přes I/O, nezměněná
zařízení se nepřepisují, změny jdou dosavadní cestou po zařízení, rozložení do vln. Sekce 4: stav simulátoru bez obrazu.
"""
import dataclasses
import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app import worker
from app.adapters.esl.simulator import SimulatorAdapter, _redis_client, device_state_key
from app.db.session import engine
from app.hardware import compat
from app.hardware.registry import get_adapter_v2
from app.models.esl import ESLDevice, ESLStatus
from app.models.hardware import Gateway
from app.services import gateway_poll
from app.services.esl_update_service import create_update_job, process_update_job
from perf.dispatcher import SqlCount
from test_8a2b6_hardware_operations import io  # noqa: F401 — sdílená transakční stráž
from test_8a2b7_dispatcher import site  # noqa: F401 — sdílená fixtura


def _sim():
    return get_adapter_v2("simulator")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _devices_on(db, site, gateway_id, count: int) -> list:  # noqa: F811
    devices = []
    for _ in range(count):
        device = ESLDevice(tenant_id=site.tenant.id, hardware_id=f"G1-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
                           display_width=296, display_height=128, display_colors=[], store_id=site.store_a.id,
                           assigned_product_id=site.product.id, status=ESLStatus.UNKNOWN, gateway_id=gateway_id,
                           provider_connection_id=site.cid)
        db.add(device)
        devices.append(device)
    db.commit()
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST")
    process_update_job(db, job)
    for device in devices:
        db.refresh(device)
    assert {d.display_sync_state for d in devices} == {"IN_SYNC"}
    db.rollback()          # poll ani transakční stráž nesmí vidět otevřenou transakci testu
    return devices


def _gateway(db, site):  # noqa: F811
    """Vlastní gateway testu (zařízení fixtury `site` na ní nejsou)."""
    gateway = Gateway(tenant_id=site.tenant.id, store_id=site.store_a.id, provider_connection_id=site.cid,
                      name=f"G1 {uuid.uuid4().hex[:6]}", kind="DEDICATED_GATEWAY", lifecycle_status="ACTIVE")
    db.add(gateway)
    db.commit()
    return gateway.id


def _group(site, gateway_id, count: int) -> gateway_poll.PollGroup:  # noqa: F811
    return gateway_poll.PollGroup(site.tenant.id, site.cid, site.store_a.id, gateway_id, count)


class _Lock:
    def extend(self):
        return True


def _poll(group, result=None) -> dict:
    result = result if result is not None else {"errors": 0}
    for key in ("devices_checked", "gateways", "bulk_calls", "bulk_quiet", "bulk_written", "per_device", "errors"):
        result.setdefault(key, 0)
    gateway_poll._poll_group(group, result, {}, _PATHS, gateway_poll._LockKeeper(_Lock(), 10_000))
    return result


_PATHS = gateway_poll._PollPaths(worker.poll_one_device, worker.poll_observed_devices)   # jako poll_device_states
_PER_DEVICE = gateway_poll._PollPaths(worker.poll_one_device)                             # dosavadní cesta po zařízení


@pytest.fixture()
def io_ops():
    ops: list = []

    def observer(operation, _prepared):
        ops.append(operation)

    compat.io_observers.append(observer)
    yield ops
    compat.io_observers.remove(observer)


# ============================================================================== 1 POLL PO BRÁNÁCH

def test_poll_reads_a_gateway_with_one_adapter_call_and_no_open_transaction(db, site, io, io_ops):  # noqa: F811
    gw = _gateway(db, site)
    _devices_on(db, site, gw, 6)
    group = _group(site, gw, 6)
    db.rollback()          # ORM atributy fixtury se čtou výše — během pollu nesmí být otevřená transakce testu
    io.calls.clear()
    io.open_transactions.clear()
    io_ops.clear()
    result = _poll(group)
    assert io_ops == ["gateway_query"]                                    # jedno volání providera na gateway
    assert result["bulk_calls"] == 1 and result["devices_checked"] >= 6 and result["errors"] == 0
    assert io.clean(), (io.calls, io.open_transactions)                   # žádná transakce přes I/O adaptéru


def test_poll_sql_per_gateway_is_constant(db, site, io):  # noqa: F811
    gw = _gateway(db, site)
    _devices_on(db, site, gw, 3)
    counts = []
    for extra in (0, 27):
        if extra:
            _devices_on(db, site, gw, extra)
        with SqlCount(engine) as counter:
            result = _poll(_group(site, gw, 3 + extra))
        assert result["per_device"] == 0 and result["bulk_quiet"] >= 3 + extra
        counts.append(counter.count)
    assert counts[0] == counts[1], counts                                  # 3 i 30 zařízení: stejný počet příkazů



def test_topology_is_loaded_once_per_tenant_and_pass(db, site, io):  # noqa: F811
    """Snímek topologie (connection + gateway) se v průchodu načte jednou na tenant; další gateway ho převezme."""
    from sqlalchemy import event as sa_event

    first, second = _gateway(db, site), _gateway(db, site)
    _devices_on(db, site, first, 2)
    _devices_on(db, site, second, 2)
    statements: list = []

    def _log(_conn, _cursor, statement, *_rest):
        statements.append(statement)

    keeper = gateway_poll._LockKeeper(_Lock(), 10_000)
    result = _poll(_group(site, first, 2))
    topology = gateway_poll._poll_group(_group(site, first, 2), result, {}, worker.poll_one_device, keeper)
    sa_event.listen(engine, "before_cursor_execute", _log)
    try:
        gateway_poll._poll_group(_group(site, second, 2), result, {}, worker.poll_one_device, keeper, topology=topology)
    finally:
        sa_event.remove(engine, "before_cursor_execute", _log)
    assert result["errors"] == 0 and result["per_device"] == 0
    assert not [s for s in statements if "esl_provider_connections" in s or "FROM gateways" in s], statements

def test_unchanged_devices_are_not_rewritten_until_the_refresh_interval(db, site, io):  # noqa: F811
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, 4)
    ids = [d.id for d in devices]
    before = dict(db.execute(text("SELECT id, updated_at FROM esl_devices WHERE id = ANY(:ids)"), {"ids": ids}).all())
    db.rollback()
    result = _poll(_group(site, gw, 4))
    after = dict(db.execute(text("SELECT id, updated_at FROM esl_devices WHERE id = ANY(:ids)"), {"ids": ids}).all())
    db.rollback()
    assert result["bulk_written"] == 0 and before == after                 # čerstvě potvrzené: žádný zápis (WAL)

    stale = _now() - timedelta(hours=2)
    db.execute(text("UPDATE esl_devices SET last_seen = :t, confirmed_at = :t WHERE id = ANY(:ids)"), {"t": stale, "ids": ids})
    db.commit()
    result = _poll(_group(site, gw, 4))
    rows = db.execute(text("SELECT confirmed_at, last_seen, display_sync_state FROM esl_devices WHERE id = ANY(:ids)"),
                      {"ids": ids}).all()
    db.rollback()
    assert result["bulk_written"] >= 4
    assert all(r.confirmed_at > stale and r.last_seen > stale and r.display_sync_state == "IN_SYNC" for r in rows)


def test_device_with_a_change_goes_through_the_per_device_path(db, site, io):  # noqa: F811
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, 3)
    _sim().set_battery(devices[0].hardware_id, 5, connection_id=site.cid)
    try:
        result = _poll(_group(site, gw, 3))
    finally:
        _sim().set_battery(devices[0].hardware_id, 95, connection_id=site.cid)
    db.refresh(devices[0])
    db.rollback()
    assert result["per_device"] == 1 and devices[0].status == ESLStatus.LOW_BATTERY
    open_events = db.execute(text("SELECT count(*) FROM system_events WHERE entity_id = :d AND event_type = 'LOW_BATTERY' "
                                  "AND NOT is_resolved"), {"d": str(devices[0].id)}).scalar()
    db.rollback()
    assert open_events == 1


def test_adapter_without_gateway_query_is_polled_per_device(db, site, io, io_ops, monkeypatch):  # noqa: F811
    gw = _gateway(db, site)
    _devices_on(db, site, gw, 2)
    descriptor = SimulatorAdapter().describe()
    plain = dataclasses.replace(descriptor, capabilities=dataclasses.replace(descriptor.capabilities,
                                                                             supports_gateway_query=False))
    monkeypatch.setattr(SimulatorAdapter, "describe", lambda self: plain)
    io_ops.clear()
    result = _poll(_group(site, gw, 2))
    assert "gateway_query" not in io_ops and io_ops.count("query") >= 2
    assert result["bulk_calls"] == 0 and result["per_device"] >= 2 and result["errors"] == 0


def test_pass_is_spread_into_waves(monkeypatch):
    groups = [gateway_poll.PollGroup(uuid.uuid4(), None, None, uuid.uuid4(), 10) for _ in range(8)]
    monkeypatch.setattr(gateway_poll, "plan", lambda db: groups)
    monkeypatch.setattr(gateway_poll.gateway_health, "blocked_routes", lambda db: SimpleNamespace(covers=lambda *a: False))
    monkeypatch.setattr(gateway_poll.store_mode_lookup, "load_non_live", lambda db: set())
    monkeypatch.setattr(gateway_poll.settings, "POLL_WAVES", 4)
    monkeypatch.setattr(gateway_poll.settings, "POLL_GATEWAY_CONCURRENCY", 1)     # pořadí volání = pořadí plánu
    clock = SimpleNamespace(now=0.0)
    started_at = []
    monkeypatch.setattr(gateway_poll, "_poll_group", lambda group, result, routes, poll_device, keeper, topology=None:
                        started_at.append((clock.now, group)))

    def sleep(seconds):
        clock.now += seconds

    gateway_poll.run_pass({}, _Lock(), poll_device=None, spread=100.0, clock=lambda: clock.now, sleep=sleep)
    assert sorted({round(t) for t, _g in started_at}) == [0, 25, 50, 75]   # 4 vlny rovnoměrně přes 100 s
    assert [g for _t, g in started_at] == groups                           # pořadí plánu zachované


def _undelivered_on(db, site, gateway_id, count: int) -> list:  # noqa: F811
    """Cenovky, které ještě nedostaly první obsah — simulátor o nich nic neví (DEVICE_NOT_FOUND)."""
    devices = [ESLDevice(tenant_id=site.tenant.id, hardware_id=f"G1N-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
                         display_width=296, display_height=128, display_colors=[], store_id=site.store_a.id,
                         assigned_product_id=site.product.id, status=ESLStatus.UNKNOWN, gateway_id=gateway_id,
                         provider_connection_id=site.cid) for _ in range(count)]
    db.add_all(devices)
    db.commit()
    ids = [d.id for d in devices]
    db.rollback()
    return ids


def _rows(db, ids) -> dict:
    rows = {r["id"]: dict(r) for r in db.execute(text("SELECT * FROM esl_devices WHERE id = ANY(:ids)"), {"ids": ids}).mappings()}
    db.rollback()
    return rows


def test_undelivered_devices_are_settled_in_bulk_without_any_write(db, site, io):  # noqa: F811
    """INERTNÍ zařízení: hromadná cesta je jen započítá (žádný zápis) — a cesta po zařízení by u nich nezměnila nic."""
    gw = _gateway(db, site)
    ids = _undelivered_on(db, site, gw, 5)
    before = _rows(db, ids)
    result = _poll(_group(site, gw, 5))
    assert result["bulk_inert"] == 5 and result["per_device"] == 0 and result["errors"] == 0
    assert _rows(db, ids) == before
    per_device = {"errors": 0}
    worker.poll_one_device(db, site.tenant.id, ids[0], per_device)          # dosavadní cesta: stejný výsledek
    assert per_device["errors"] == 0 and _rows(db, ids) == before


def test_undelivered_device_with_something_to_settle_goes_per_device(db, site, io):  # noqa: F811
    """Otevřený ESL_OFFLINE (návrat na dosah se musí vyřešit) nebo jiný stav než výsledek -> cesta po zařízení."""
    from app.services.notification_service import notify_esl_offline

    gw = _gateway(db, site)
    ids = _undelivered_on(db, site, gw, 3)
    notify_esl_offline(db, tenant_id=site.tenant.id, device_id=str(ids[0]), hardware_id="x", commit=True)
    db.execute(text("UPDATE esl_devices SET status = 'ONLINE' WHERE id = :d"), {"d": ids[1]})
    db.commit()
    result = _poll(_group(site, gw, 3))
    assert result["bulk_inert"] == 1 and result["per_device"] == 2 and result["errors"] == 0
    rows = _rows(db, ids)
    assert rows[ids[1]]["status"] == "UNKNOWN"                                 # cesta po zařízení zapsala výsledek
    still_open = db.execute(text("SELECT count(*) FROM system_events WHERE entity_id = :d AND event_type = 'ESL_OFFLINE' "
                                 "AND NOT is_resolved"), {"d": str(ids[0])}).scalar()
    db.rollback()
    assert still_open == 0                                                     # vyřešil ho lifecycle po zařízení


def _gateways_with(db, site, count: int, devices: int) -> list:  # noqa: F811
    return [(gw, _devices_on(db, site, gw, devices)) for gw in (_gateway(db, site) for _ in range(count))]


def test_wave_gateways_are_polled_concurrently_with_merged_counters(db, site, io, monkeypatch):  # noqa: F811
    built = _gateways_with(db, site, 6, 3)
    groups = [_group(site, gw, 3) for gw, _devices in built]
    monkeypatch.setattr(gateway_poll, "plan", lambda _db: groups)
    monkeypatch.setattr(gateway_poll.settings, "POLL_GATEWAY_CONCURRENCY", 4)
    monkeypatch.setattr(gateway_poll.settings, "POLL_WAVES", 2)
    threads = set()
    real = gateway_poll._poll_group

    def _tracked(*args, **kwargs):
        import threading
        threads.add(threading.get_ident())
        return real(*args, **kwargs)

    monkeypatch.setattr(gateway_poll, "_poll_group", _tracked)
    io.calls.clear()
    io.open_transactions.clear()
    result = gateway_poll.run_pass({}, _Lock(), poll_device=worker.poll_one_device, spread=0.0)
    assert result["gateways"] == 6 and result["devices_checked"] == 18 and result["bulk_quiet"] == 18
    assert result["errors"] == 0 and result["per_device"] == 0
    assert len(threads) > 1                                                    # gateway vlny běžely ve více vláknech
    assert io.clean(), (io.calls, io.open_transactions)                       # i souběžně: žádná transakce přes I/O


def test_lost_lock_in_a_concurrent_wave_ends_the_pass(db, site, io, monkeypatch):  # noqa: F811
    built = _gateways_with(db, site, 3, 2)
    groups = [_group(site, gw, 2) for gw, _devices in built]
    monkeypatch.setattr(gateway_poll, "plan", lambda _db: groups)
    monkeypatch.setattr(gateway_poll.settings, "POLL_GATEWAY_CONCURRENCY", 4)

    class _Lost:
        def extend(self):
            return False

    result = gateway_poll.run_pass({}, _Lost(), poll_device=worker.poll_one_device, spread=0.0, batch=1)
    assert result.get("lock_lost") is True


def test_overlap_lock_is_never_extended_inside_a_poll_transaction(db, site, monkeypatch):  # noqa: F811
    """Prodloužení locku je I/O (Redis): při výpadku Redis nesmí držet otevřenou čtecí transakci gateway."""
    import threading

    from sqlalchemy import event as sa_event

    gw = _gateway(db, site)
    _devices_on(db, site, gw, 3)
    group = _group(site, gw, 3)
    db.rollback()          # atributy fixtury (líné načtení) otevírají transakci TESTU — ta se nesmí započítat
    open_by_thread: dict = {}
    guard = threading.Lock()

    def _begin(connection):
        with guard:
            open_by_thread[id(connection.connection.dbapi_connection)] = threading.get_ident()

    def _end(connection):
        with guard:
            open_by_thread.pop(id(connection.connection.dbapi_connection), None)

    held_at_extend = []

    class _Watching:
        def extend(self):
            with guard:
                held_at_extend.append(sum(1 for t in open_by_thread.values() if t == threading.get_ident()))
            return True

    for name, handler in (("begin", _begin), ("commit", _end), ("rollback", _end)):
        sa_event.listen(engine, name, handler)
    try:
        result = {k: 0 for k in ("devices_checked", "gateways", "bulk_calls", "bulk_quiet", "bulk_written", "per_device",
                                 "errors")}
        keeper = gateway_poll._LockKeeper(_Watching(), 1)          # druhá gateway prodlužuje lock
        for _ in range(2):
            gateway_poll._poll_group(group, result, {}, worker.poll_one_device, keeper)
    finally:
        for name, handler in (("begin", _begin), ("commit", _end), ("rollback", _end)):
            sa_event.remove(engine, name, handler)
    assert result["errors"] == 0 and held_at_extend and set(held_at_extend) == {0}, held_at_extend


# ============================================================================== 4 PAMĚŤ SIMULÁTORU

def test_simulator_state_holds_no_image(db, site):  # noqa: F811
    gw = _gateway(db, site)
    device = _devices_on(db, site, gw, 1)[0]
    raw = _redis_client.get(device_state_key(site.cid, device.hardware_id))
    stored = json.loads(raw)
    assert not any("image" in key for key in stored)
    assert stored["confirmed_checksum"] == stored["pending_checksum"]
    assert stored["confirmed_fingerprint"] == device.confirmed_fingerprint
    assert len(raw) < 600                                                  # kompaktní záznam (výchozí hodnoty vynechány)
    assert _redis_client.memory_usage(device_state_key(site.cid, device.hardware_id)) < 1024


def test_reading_does_not_rewrite_simulator_state(db, site):  # noqa: F811
    gw = _gateway(db, site)
    device = _devices_on(db, site, gw, 1)[0]
    key = device_state_key(site.cid, device.hardware_id)
    before = _redis_client.get(key)
    target = compat.build_device_target(device)
    context = compat.build_adapter_context(device)
    db.rollback()
    for _ in range(3):
        _sim().query_gateway(context, gw, [target], fresh=True)
        _sim().query(context, [target], fresh=True)
    assert _redis_client.get(key) == before                               # čtení stav nepřepisuje


# ============================================================================== 2 PERIODICKÉ ÚLOHY

def test_overlapping_periodic_run_is_skipped_and_logged(caplog):
    """Guard: běh, který najde lock předchozího (neskončeného) běhu, nic nedělá a zaloguje přeskočení."""
    from app.core.task_lock import TaskLock
    from app.services.ops_service import get_redis_client

    held = TaskLock(get_redis_client(), "reconcile_campaign_render_state", ttl_seconds=30)
    assert held.acquire()
    try:
        with caplog.at_level("WARNING", logger="app.core.task_lock"):
            result = worker.reconcile_campaign_render_state_task()
    finally:
        held.release()
    assert result == {"skipped": "overlap"}
    assert "periodic_task_skipped_overlap" in caplog.text


def test_raw_sql_changes_move_updated_at_for_change_detection(db, site):  # noqa: F811
    """Trigger: přímé SQL (ERP sync, nástroje) posune updated_at produktu, promoce i kampaně (položka kampaně ji
    „dotkne“) — detekce změn periodických úloh na tom stojí."""
    before = db.execute(text("SELECT updated_at FROM products WHERE id = :p"), {"p": site.product.id}).scalar()
    db.rollback()
    db.execute(text("UPDATE products SET base_price = base_price + 1 WHERE id = :p"), {"p": site.product.id})
    db.commit()
    after = db.execute(text("SELECT updated_at FROM products WHERE id = :p"), {"p": site.product.id}).scalar()
    db.rollback()
    assert after > before


def test_promotion_window_and_edit_are_detected_as_changes(db, site):  # noqa: F811
    from app.models.product import Promotion
    from app.services import incremental_jobs

    now = _now()
    starting = Promotion(tenant_id=site.tenant.id, product_id=site.product.id, promo_price=10,
                         starts_at=now - timedelta(seconds=30), ends_at=now + timedelta(days=1), is_active=True)
    db.add(starting)
    db.commit()
    since_at = now - timedelta(minutes=1)
    assert site.product.id in incremental_jobs.promotion_products(db, site.tenant.id, since_at, now)
    db.rollback()
    # Starší watermark než změna: nic; konec okna v intervalu: změna.
    db.execute(text("UPDATE promotions SET updated_at = now() - interval '1 hour', starts_at = now() - interval '1 hour', "
                    "ends_at = now() - interval '10 seconds' WHERE id = :i"), {"i": starting.id})
    db.commit()
    assert site.product.id in incremental_jobs.promotion_products(db, site.tenant.id, now - timedelta(seconds=40), _now())
    db.rollback()
    devices = incremental_jobs.devices_of_products(db, site.tenant.id, {site.product.id})
    db.rollback()
    assert {site.a1.id, site.b.id} <= devices


def test_rolling_sweep_covers_the_whole_set_and_wraps(db, monkeypatch):
    from app.services import incremental_jobs

    monkeypatch.setattr(incremental_jobs.settings, "PERIODIC_SWEEP_BATCH", 2)
    ids = sorted(uuid.uuid4() for _ in range(5))
    values = ", ".join(f"('{i}'::uuid)" for i in ids)
    statement = text(f"SELECT id FROM (VALUES {values}) v(id) WHERE id > :after0 ORDER BY id LIMIT :limit")
    name = f"test-sweep-{uuid.uuid4().hex[:8]}"
    seen = []
    for _ in range(4):
        seen.append(incremental_jobs._swept(db, name, statement, {}, limit=2))
    assert seen[0] + seen[1] + seen[2] == ids                               # celá množina po dávkách
    assert seen[3] == ids[:2]                                               # pak znovu od začátku
    db.execute(text("DELETE FROM periodic_task_cursors WHERE name = :n"), {"n": name})
    db.commit()


def test_pairs_sweep_reads_a_bounded_window_and_still_covers_every_pair(db, site):  # noqa: F811
    """ADR 8A-SCALE-1G/14: LIMIT omezuje surové řádky cenovek (okno po indexu), ne deduplikované dvojice —
    jinak DISTINCT agreguje všechno za kurzorem. Dvojice rozdělená hranicí okna se pokryje, průchod doběhne."""
    from app.services import incremental_jobs

    for _ in range(2):                    # (store_a, product) má 4 cenovky, (store_b, product) 1
        db.add(ESLDevice(tenant_id=site.tenant.id, hardware_id=f"G1W-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
                         display_width=296, display_height=128, display_colors=[], store_id=site.store_a.id,
                         assigned_product_id=site.product.id, status=ESLStatus.UNKNOWN))
    db.commit()
    params = {"tenant": site.tenant.id, "limit": 2, **incremental_jobs._after_params(None, 2)}
    rows = db.execute(incremental_jobs._PAIRS_SWEEP, params).all()
    db.rollback()
    assert rows and {row[2] for row in rows} == {2}                         # okno = 2 surové řádky
    name = f"test-pairs-{uuid.uuid4().hex[:8]}"
    seen, batches = set(), 0
    while True:
        keys = incremental_jobs._swept(db, name, incremental_jobs._PAIRS_SWEEP, {"tenant": site.tenant.id},
                                       limit=2, key_columns=2, windowed=True)
        batches += 1
        assert len(keys) <= 2
        seen |= set(keys)
        if incremental_jobs.load_cursor(db, name).sweep_key is None:
            break
        assert batches < 10
    assert seen == {(site.store_a.id, site.product.id), (site.store_b.id, site.product.id)}
    assert batches >= 2                                                     # 5 cenovek po oknech 2
    db.execute(text("DELETE FROM periodic_task_cursors WHERE name = :n"), {"n": name})
    db.commit()


def test_selling_price_history_for_given_pairs_only(db, site):  # noqa: F811
    from app.services.pricing_service import observe_selling_prices

    pair = (site.store_a.id, site.product.id)
    result = observe_selling_prices(db, tenant_id=site.tenant.id, pairs_by_tenant={site.tenant.id: {pair}})
    assert result["pairs"] == 1 and result["chunks"] == 1
    rows = db.execute(text("SELECT count(*) FROM selling_price_history WHERE tenant_id = :t AND store_id = :s "
                           "AND product_id = :p"), {"t": site.tenant.id, "s": pair[0], "p": pair[1]}).scalar()
    other = db.execute(text("SELECT count(*) FROM selling_price_history WHERE tenant_id = :t AND store_id = :s"),
                       {"t": site.tenant.id, "s": site.store_b.id}).scalar()
    db.rollback()
    assert rows == 1 and other == 0


# ============================================================================== 3 RETENCE

def _counts(db, tenant_id) -> dict:
    tables = ("shelf_price_history", "selling_price_history", "audit_logs", "hardware_operations",
              "hardware_operation_attempts", "esl_update_jobs", "esl_update_job_items", "esl_renders", "system_events")
    out = {t: db.execute(text(f"SELECT count(*) FROM {t} WHERE tenant_id = :t"), {"t": tenant_id}).scalar() for t in tables}
    db.rollback()
    return out


def _aged_world(db, site):  # noqa: F811
    """Zařízení se dvěma obsahy (dvě operace), stará první operace i job, vyřešená stará událost, historie cen."""
    from app.services.pricing_service import observe_selling_prices

    gw = _gateway(db, site)
    device = _devices_on(db, site, gw, 1)[0]
    db.execute(text("UPDATE products SET base_price = base_price + 3 WHERE id = :p"), {"p": site.product.id})
    db.commit()
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    process_update_job(db, job)
    observe_selling_prices(db, tenant_id=site.tenant.id)
    old = _now() - timedelta(days=400)
    first_op = db.execute(text("SELECT id FROM hardware_operations WHERE device_id = :d ORDER BY created_at LIMIT 1"),
                          {"d": device.id}).scalar()
    db.execute(text("UPDATE hardware_operations SET created_at = :t, finished_at = :t WHERE id = :o"), {"t": old, "o": first_op})
    db.execute(text("UPDATE esl_update_jobs SET created_at = :t WHERE id IN (SELECT job_id FROM esl_update_job_items "
                    "WHERE esl_device_id = :d) AND id <> :j"), {"t": old, "d": device.id, "j": job.id})
    db.execute(text("""INSERT INTO system_events (id, tenant_id, "timestamp", event_type, severity, message, is_resolved, resolved_at)
                       VALUES (gen_random_uuid(), :t, :old, 'TEST_OLD', 'INFO', 'stará vyřešená', true, :old)"""),
               {"t": site.tenant.id, "old": old})
    db.commit()
    return device, first_op


def test_retention_deletes_only_what_it_should_and_never_protected_tables(db, site):  # noqa: F811
    from app.services import data_retention_service

    device, first_op = _aged_world(db, site)
    before = _counts(db, site.tenant.id)
    report = data_retention_service.run(db, dry_run=False, tenant_id=site.tenant.id)
    after = _counts(db, site.tenant.id)
    entry = report["tenants"][str(site.tenant.id)]
    for table in ("shelf_price_history", "selling_price_history", "audit_logs"):
        assert after[table] == before[table], table                       # zákonná evidence a audit: nikdy
    assert entry["operations"]["processed"] >= 1 and after["hardware_operations"] == before["hardware_operations"] - entry["operations"]["processed"]
    assert db.execute(text("SELECT count(*) FROM hardware_operations WHERE id = :o"), {"o": first_op}).scalar() == 0
    assert db.execute(text("SELECT count(*) FROM hardware_operations WHERE device_id = :d"), {"d": device.id}).scalar() >= 1
    assert entry["events"]["processed"] >= 1 and entry["jobs"]["processed"] >= 1
    db.rollback()
    # Mladší než lhůta zůstává: druhý běh nemá co mazat u operací tohoto zařízení.
    again = data_retention_service.run(db, dry_run=False, tenant_id=site.tenant.id)["tenants"][str(site.tenant.id)]
    assert again["operations"]["processed"] == 0 and again["events"]["processed"] == 0


def test_retention_dry_run_changes_nothing(db, site):  # noqa: F811
    from app.services import data_retention_service

    _aged_world(db, site)
    before = _counts(db, site.tenant.id)
    report = data_retention_service.run(db, dry_run=True, tenant_id=site.tenant.id)
    assert report["mode"] == "dry-run" and report["tenants"][str(site.tenant.id)]["operations"]["eligible"] >= 1
    assert _counts(db, site.tenant.id) == before


def test_tenant_override_disables_a_category(db, site):  # noqa: F811
    from app.services import data_retention_service

    _aged_world(db, site)
    data_retention_service.configure(db, site.tenant.id, {"events_days": 0, "operations_days": 30})
    entry = data_retention_service.run(db, dry_run=False, tenant_id=site.tenant.id)["tenants"][str(site.tenant.id)]
    assert entry["events"] == {"days": 0, "eligible": 0, "processed": 0} and entry["operations"]["days"] == 30
    with pytest.raises(ValueError):
        data_retention_service.validate_config({"operations_days": 3})       # nejméně 7 dní nebo 0
    with pytest.raises(ValueError):
        data_retention_service.validate_config({"shelf_price_history_days": 30})   # chráněná data nejsou kategorie


def test_transaction_trace_ignores_autocommit_connections(monkeypatch, caplog):
    """Tracer dlouhých transakcí: transakce delší než mez se zapíše, spojení v AUTOCOMMIT (zámek relace porovnání
    s pokladnou) se nepočítá — v PostgreSQL žádnou transakci nedrží."""
    import logging
    import time

    from sqlalchemy import create_engine

    from app.core import sql_gap_trace

    monkeypatch.setenv("ESL_TX_TRACE_MS", "50")
    traced = create_engine(engine.url, pool_size=1, max_overflow=0)
    try:
        assert sql_gap_trace.install_transaction_trace(traced)
        with caplog.at_level(logging.WARNING, logger="app.sql_gap_trace"):
            with traced.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
                connection.execute(text("SELECT 1"))
                time.sleep(0.1)
                connection.execute(text("SELECT 1"))
            assert not [r for r in caplog.records if r.getMessage() == "long_transaction"]
            with traced.connect() as connection:
                connection.execute(text("SELECT 1"))
                time.sleep(0.1)
                connection.commit()
        assert len([r for r in caplog.records if r.getMessage() == "long_transaction"]) == 1
    finally:
        traced.dispose()


def test_hardware_executor_never_holds_a_message_waiting_for_a_thread():
    """Výpadek brokeru: zprávu čekající ve workeru na volné vlákno Celery zahodí (Consumer.on_close). Potvrzení až po
    provedení (acks_late) + prefetch 1 na vlákno => worker drží nejvýš tolik zpráv, kolik jich právě běží."""
    import pathlib

    assert worker.execute_hardware_operation_task.acks_late is True
    root = pathlib.Path(__file__).resolve().parents[1]
    for compose in ("docker-compose.yml", "docker-compose.prod.yml", "docker-compose.scale.yml"):
        path = root.parent / compose
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if '"-Q", "hardware"' in line or "-Q hardware " in line:
                assert "prefetch-multiplier=1" in line, (compose, line)


# --- 8A-SCALE-1G/10: zařízení se změnou po částech ---------------------------------------------------------------------

_KINDS = ("low_battery", "offline", "drift_pending_item", "drift_recovery", "quiet", "low_battery", "offline")


def _perturbed_gateway(db, site):  # noqa: F811
    """Gateway se zařízeními v různých stavech (viz _KINDS) — stejné změny jako dostane druhá gateway."""
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, len(_KINDS))
    sim = _sim()
    for kind, device in zip(_KINDS, devices):
        if kind == "low_battery":
            sim.set_battery(device.hardware_id, 5, connection_id=site.cid)
        elif kind == "offline":
            sim.set_online(device.hardware_id, False, connection_id=site.cid)
        elif kind.startswith("drift"):
            db.execute(text("UPDATE esl_devices SET desired_version = COALESCE(desired_version, 0) + 1, "
                            "desired_fingerprint = md5(random()::text), display_sync_state = 'PENDING' WHERE id = :d"),
                       {"d": device.id})
            db.commit()
            if kind == "drift_pending_item":
                create_update_job(db, tenant_id=site.tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
                db.commit()
    db.rollback()
    return gw, devices


def _restore(site, devices) -> None:  # noqa: F811
    sim = _sim()
    for device in devices:
        sim.set_battery(device.hardware_id, 95, connection_id=site.cid)
        sim.set_online(device.hardware_id, True, connection_id=site.cid)


def _outcome(db, devices) -> list:
    out = []
    for kind, device in zip(_KINDS, devices):
        row = db.execute(text(
            "SELECT status::text, sync_status::text, display_sync_state, battery_percentage, delivery_backoff_reason, "
            "last_error IS NULL, actual_price IS NOT DISTINCT FROM desired_price FROM esl_devices WHERE id = :d"),
            {"d": device.id}).one()
        events = sorted(db.execute(text(
            "SELECT event_type, is_resolved FROM system_events WHERE entity_id = :d"), {"d": str(device.id)}).all())
        recovery = db.execute(text(
            "SELECT count(*) FROM esl_update_jobs j JOIN esl_update_job_items i ON i.job_id = j.id "
            "WHERE i.esl_device_id = :d AND j.reason = 'AUTO_RECONCILIATION'"), {"d": device.id}).scalar()
        out.append((kind, tuple(row), [tuple(e) for e in events], recovery))
    db.rollback()
    return out


def _poll_with(paths, group) -> dict:
    result = {k: 0 for k in ("devices_checked", "gateways", "bulk_calls", "bulk_quiet", "bulk_written", "per_device",
                             "errors")}
    gateway_poll._poll_group(group, result, {}, paths, gateway_poll._LockKeeper(_Lock(), 10_000))
    return result


def test_chunked_path_decides_exactly_like_the_per_device_path(db, site, io, monkeypatch):  # noqa: F811
    """Stejné změny na dvou gateway: po zařízení vs. po částech (3 zařízení na část, tj. víc částí) -> stejné řádky,
    incidenty i recovery joby, stejná počítadla."""
    monkeypatch.setattr(worker.settings, "POLL_OBSERVED_CHUNK", 3)
    gw_a, devices_a = _perturbed_gateway(db, site)
    gw_b, devices_b = _perturbed_gateway(db, site)
    try:
        result_a = _poll_with(_PER_DEVICE, _group(site, gw_a, len(_KINDS)))
        result_b = _poll_with(_PATHS, _group(site, gw_b, len(_KINDS)))
    finally:
        _restore(site, devices_a + devices_b)
    assert result_a == result_b and result_b["per_device"] == len(_KINDS) - 1 and result_b["errors"] == 0
    a, b = _outcome(db, devices_a), _outcome(db, devices_b)
    assert a == b
    by_kind = {kind: (row, events, recovery) for kind, row, events, recovery in b}
    assert by_kind["low_battery"][0][0] == "LOW_BATTERY" and ("LOW_BATTERY", False) in by_kind["low_battery"][1]
    assert by_kind["offline"][0][0] == "OFFLINE" and ("ESL_OFFLINE", False) in by_kind["offline"][1]
    assert by_kind["drift_pending_item"][2] == 0 and ("PRICE_MISMATCH", False) in by_kind["drift_pending_item"][1]
    assert by_kind["drift_recovery"][2] == 1                                  # recovery jen bez čekající položky
    assert by_kind["quiet"][1] == []


def test_chunked_path_uses_fewer_statements_than_per_device(db, site, io, monkeypatch):  # noqa: F811
    monkeypatch.setattr(worker.settings, "POLL_OBSERVED_CHUNK", 5)
    counts = {}
    for name, paths in (("per_device", _PER_DEVICE), ("chunked", _PATHS)):
        gw = _gateway(db, site)
        devices = _devices_on(db, site, gw, 10)
        for device in devices:
            _sim().set_battery(device.hardware_id, 5, connection_id=site.cid)
        try:
            with SqlCount(engine) as counter:
                result = _poll_with(paths, _group(site, gw, 10))
        finally:
            _restore(site, devices)
        assert result["per_device"] == 10 and result["errors"] == 0
        counts[name] = counter.count
    assert counts["chunked"] < counts["per_device"] * 0.7, counts


def test_failed_chunk_falls_back_to_one_device_at_a_time(db, site, io, monkeypatch):  # noqa: F811
    """Chyba rozhodnutí jednoho zařízení: část se vrátí a projde po jednom — chybné zařízení = 1 chyba, ostatní
    zařízení části se vyřídí jako dřív."""
    monkeypatch.setattr(worker.settings, "POLL_OBSERVED_CHUNK", 5)
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, 4)
    for device in devices:
        _sim().set_battery(device.hardware_id, 5, connection_id=site.cid)
    broken = devices[1].id
    real = worker.confirm_device_state

    def _confirm(db_, device, **kwargs):
        if device.id == broken:
            raise RuntimeError("boom")
        return real(db_, device, **kwargs)

    monkeypatch.setattr(worker, "confirm_device_state", _confirm)
    try:
        result = _poll_with(_PATHS, _group(site, gw, 4))
    finally:
        _restore(site, devices)
    assert result["errors"] == 1 and result["per_device"] == 4
    statuses = {r[0]: r[1] for r in db.execute(text("SELECT id, status::text FROM esl_devices WHERE id = ANY(:ids)"),
                                                  {"ids": [d.id for d in devices]})}
    db.rollback()
    assert statuses[broken] != "LOW_BATTERY"
    assert all(statuses[d.id] == "LOW_BATTERY" for d in devices if d.id != broken)


def test_chunked_path_skips_a_device_held_by_an_operation(db, site, io, monkeypatch):  # noqa: F811
    monkeypatch.setattr(worker.settings, "POLL_OBSERVED_CHUNK", 5)
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, 3)
    for device in devices:
        _sim().set_battery(device.hardware_id, 5, connection_id=site.cid)
    holder = engine.connect()
    try:
        holder.execute(text("SELECT id FROM esl_devices WHERE id = :d FOR UPDATE"), {"d": devices[0].id})
        result = _poll_with(_PATHS, _group(site, gw, 3))
    finally:
        holder.rollback()
        holder.close()
        _restore(site, devices)
    assert result["skipped_locked"] == 1 and result["errors"] == 0
    statuses = [db.execute(text("SELECT status::text FROM esl_devices WHERE id = :d"), {"d": d.id}).scalar()
                for d in devices]
    db.rollback()
    assert statuses[0] != "LOW_BATTERY" and statuses[1:] == ["LOW_BATTERY", "LOW_BATTERY"]


def test_dispatcher_tick_never_runs_twice_at_once():
    """Ticky nahromaděné za výpadku brokeru se doručí naráz: druhý souběžný tick se přeskočí (ADR 8A-SCALE-1G/10)."""
    from app.core.task_lock import TaskLock
    from app.services.ops_service import get_redis_client

    held = TaskLock(get_redis_client(), "dispatch_hardware_operations", ttl_seconds=30)
    assert held.acquire()
    try:
        assert worker.dispatch_hardware_operations_task() == {"skipped": "overlap"}
    finally:
        held.release()


# --- 8A-SCALE-1G/11: zámek zařízení je FOR NO KEY UPDATE -----------------------------------------------------------

@pytest.mark.parametrize("paths", ["chunked", "per_device"])
def test_open_job_insert_does_not_block_or_skip_device_lock(db, site, io, monkeypatch, paths):  # noqa: F811
    """Neukončená transakce, která zakládá job s položkami na zařízení (ERP import, ADR 8A-SCALE-1G/11), drží jen
    FOR KEY SHARE z cizího klíče — zámek zařízení (FOR NO KEY UPDATE) na ni nečeká a SKIP LOCKED zařízení nepřeskočí."""
    from sqlalchemy.orm import Session

    monkeypatch.setattr(worker.settings, "POLL_OBSERVED_CHUNK", 5)
    gw = _gateway(db, site)
    devices = _devices_on(db, site, gw, 3)
    for device in devices:
        _sim().set_battery(device.hardware_id, 5, connection_id=site.cid)
    holder = engine.connect()
    importer = Session(bind=holder)
    try:
        create_update_job(importer, tenant_id=site.tenant.id, device_ids=[d.id for d in devices], requested_by=None,
                          reason="ERP_SYNC", commit=False)
        importer.flush()                                             # položky vložené (FK: FOR KEY SHARE), bez commitu
        locked = db.execute(text("SELECT id FROM esl_devices WHERE id = ANY(:ids) FOR NO KEY UPDATE NOWAIT"),
                            {"ids": [d.id for d in devices]}).all()
        db.rollback()
        assert len(locked) == 3
        result = _poll_with(_PATHS if paths == "chunked" else _PER_DEVICE, _group(site, gw, 3))
    finally:
        importer.rollback()
        importer.close()
        holder.close()
        _restore(site, devices)
    assert result.get("skipped_locked", 0) == 0 and result["errors"] == 0
    statuses = [db.execute(text("SELECT status::text FROM esl_devices WHERE id = :d"), {"d": d.id}).scalar()
                for d in devices]
    db.rollback()
    assert statuses == ["LOW_BATTERY"] * 3


# --- 8A-SCALE-1G/12: čtecí fáze minutových reconcile úloh v krátkých transakcích ----------------------------------

@pytest.mark.parametrize("task", ["promotion", "campaign"])
def test_reconcile_read_phase_uses_short_transactions(db, site, task):  # noqa: F811
    """Čtení vstupů (zařízení, produkty, rozpracované položky, kampaně, promoce) není jedna společná transakce:
    žádná čistě čtecí transakce nemá víc než 2 dotazy (pod zátěží S5 trvala společná 1,08 s)."""
    from decimal import Decimal

    from sqlalchemy import event

    from app.models.product import Promotion
    from app.services.esl_update_service import reconcile_campaign_render_state, reconcile_promotion_prices

    now = _now()
    db.add(Promotion(tenant_id=site.tenant.id, product_id=site.product.id, promo_price=Decimal("1.00"),
                     starts_at=now - timedelta(hours=1), ends_at=now + timedelta(hours=1), is_active=True))
    db.commit()
    device_ids = [row[0] for row in db.execute(text("SELECT id FROM esl_devices WHERE assigned_product_id = :p"),
                                                 {"p": site.product.id})]
    db.rollback()
    assert device_ids
    open_tx: dict = {}
    finished: list = []

    def _statement(conn, _cursor, statement, *_args):
        open_tx.setdefault(id(conn), []).append(statement.lstrip().split(None, 1)[0].upper())

    def _end(conn):
        finished.append(open_tx.pop(id(conn), []))

    event.listen(engine, "before_cursor_execute", _statement)
    event.listen(engine, "rollback", _end)
    event.listen(engine, "commit", _end)
    try:
        if task == "promotion":
            reconcile_promotion_prices(db, now=now, tenant_id=site.tenant.id, device_ids=device_ids)
        else:
            reconcile_campaign_render_state(db, now=now, tenant_id=site.tenant.id, device_ids=device_ids)
    finally:
        event.remove(engine, "before_cursor_execute", _statement)
        event.remove(engine, "rollback", _end)
        event.remove(engine, "commit", _end)
        db.rollback()
    reads = [tx for tx in finished if tx and set(tx) == {"SELECT"}]
    assert reads and max(len(tx) for tx in reads) <= 2, reads


# --- 8A-SCALE-1G/13: přepočet souhrnů prodejen — sestavení příkazu mimo transakci, menší části ------------------------

def test_store_summary_statement_is_built_outside_the_transaction(db, monkeypatch):
    """Sestavení velkého upsertu (pod zátěží 160–260 ms CPU) neběží uvnitř transakce části (ADR 8A-SCALE-1G/13)."""
    from app.services import store_summary_service

    real = store_summary_service._recompute_statement
    open_at_build: list = []

    def _build(now, part, *rows):                  # 8A-SCALE-2F: + předem spočtené čítače zařízení
        open_at_build.append(db.in_transaction())
        return real(now, part, *rows)

    monkeypatch.setattr(store_summary_service, "_recompute_statement", _build)
    result = store_summary_service.recompute(db)
    assert "skipped" not in result and open_at_build and not any(open_at_build)
    assert store_summary_service.settings.STORE_SUMMARY_CHUNK == 5
