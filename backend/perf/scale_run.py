"""
8A-SCALE-1: scénáře zátěžového testu nad stackem esl-scale (data: perf.scale_seed). Kód aplikace se nemění — scénáře
volají produkční funkce (update joby, dispatch do Celery, porovnání s pokladnou, přepočet souhrnů) a měří.

    python -m perf.scale_run s1 --size 50000              # první doručení na všechny cenovky
    python -m perf.scale_run s2 --size 50000 [--api] [--tag s4]   # změna ceny 20 % produktů (+ zátěž API)
    python -m perf.scale_run s3 --size 50000              # 10 prodejen offline, změna cen, návrat
    python -m perf.scale_run s7 | s8 --size 50000         # porovnání s pokladnou / přepočet souhrnů

Výpadek Redisu (S4) a kill -9 workeru (S5) dělá hostitel během běhu `s2` (scripts/perf/scale.sh). Každý scénář zapíše
/results/<size>/<tag>.json a vzorky <tag>-samples.csv (po 2 s: fronta, rozpočty, zámky, spojení).
"""
import argparse
import csv
import io
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from perf import scale_guard

OPEN = "('QUEUED','DISPATCHING','SUBMITTED','ACCEPTED','VERIFY_REQUIRED')"          # práce, která má doběhnout sama
WAITING = "('RETRY_WAIT','WAITING_CONNECTIVITY')"                                    # čeká na backoff / konektivitu
SAMPLE_SECONDS = 1.0                                                                 # 8A-SCALE-1F: využití rozpočtu po 1 s
HEAVY_EVERY = 5                                                                      # fronta a způsobilé prodejny po 5 vzorcích
# „idle in transaction = 0“: transakce nečinná déle než tato mez. Okamžik mezi dvěma příkazy téže krátké transakce
# nečinností není; mez je pod nejkratší simulovanou odezvou brány (200 ms), takže transakce držená přes I/O ji překročí.
IDLE_IN_TX_MS = 150
# Rozhodnutí zadavatele 2026-10-14 (gates/scale-1f.json, ADR 8A-SCALE-1F/9): tvrdé „= 0“ platí pro dispatcher,
# executory a dávkové workery (fronty doručovací cesty); minutové úlohy (fronta `celery`, beat) a poll se měří jako
# nález pro 8A-SCALE-1G; API a harness informativně. Neznámý / prázdný application_name = konzervativně doručovací.
DELIVERY_QUEUES = frozenset({"dispatch", "hardware", "hardware_serial", "updates"})


def idle_origin(app_name: str | None) -> str:
    """application_name spojení -> původce: delivery | minute_tasks | polling | api | harness | other."""
    name = app_name or ""
    if name.startswith("esl-worker:"):
        queues = {queue.strip() for queue in name.split(":", 1)[1].split(",") if queue.strip()}
        if queues & DELIVERY_QUEUES or not queues:
            return "delivery"                       # i smíšený worker (DEV: celery,polling,updates,…) = tvrdé
        return "polling" if queues == {"polling"} else "minute_tasks"
    if name == "esl-beat":
        return "minute_tasks"
    if name in ("esl-uvicorn", "esl-gunicorn"):
        return "api"
    if name.startswith("esl-scale_") or name in ("esl-psql", "psql"):
        return "harness"
    return "delivery" if not name.startswith("esl-") else "other"


def now() -> datetime:
    return datetime.now(timezone.utc)


def q(db, sql: str, **params):
    out = db.execute(text(sql), params).all()
    db.rollback()
    return out


def results_dir(size: int) -> str:
    """/results/<velikost>[/<SCALE_RUN_DIR>] — druhý běh pravidla dvou běhů (zámky) má vlastní podadresář."""
    path = os.path.join(os.environ.get("BENCH_RESULTS_DIR", "/results"), str(size), os.environ.get("SCALE_RUN_DIR", ""))
    os.makedirs(path, exist_ok=True)
    return path


LOCK_POLL_SECONDS = 0.1                                                              # monitor zámků: dotaz po 100 ms
LOCK_RECORD_S = 0.3        # zaznamenat od 0,3 s pozorovaného čekání (rezerva pod 0,5 s na interval dotazu a CPU)
LOCK_REPORT_S = 0.5        # pokyn zadavatele k běhu 3: u každého čekání nad 500 ms musí být zachycen držitel


class LockMonitor(threading.Thread):
    """Běh 3 (rozhodnutí zadavatele 2026-10-15): každé čekání na zámek nad 500 ms musí mít zachyceného DRŽITELE.

    Vlastní spojení v autocommitu, dotaz každých LOCK_POLL_SECONDS: všechna čekání na zámek (bez ohledu na délku)
    s držiteli z pg_blocking_pids — PID, application_name, stav, stáří transakce, poslední příkaz, adresa. Čekání
    = (PID čekajícího, query_start); drží se nejdelší pozorování a sjednocení všech zachycených držitelů. Navíc
    registr PID -> application_name všech spojení (po 1 s), aby šel držitel z logu PostgreSQL („Process holding
    the lock: N“) dohledat i zpětně (scale_gate_1f.lock_holder_coverage)."""
    WAITS = r"""
        SELECT w.pid, w.query_start, extract(epoch FROM clock_timestamp() - w.query_start), w.wait_event, w.application_name,
               left(regexp_replace(w.query, '\s+', ' ', 'g'), 120), b.pid, b.application_name, b.state,
               extract(epoch FROM clock_timestamp() - b.xact_start), left(regexp_replace(b.query, '\s+', ' ', 'g'), 200),
               host(b.client_addr)
        FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS blocker(pid)
        LEFT JOIN pg_stat_activity b ON b.pid = blocker.pid
        WHERE w.wait_event_type = 'Lock'"""
    WAITERS_ONLY = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
    REGISTRY = "SELECT pid, application_name FROM pg_stat_activity WHERE datname = current_database()"

    def __init__(self, started: float):
        super().__init__(daemon=True)
        self.stop_event, self.started = threading.Event(), started
        self.events: dict = {}                              # (pid, query_start) -> čekání a jeho držitelé
        self.registry: dict = {}                            # "pid" -> [application_name, ...] (PID se může recyklovat)
        self.polls = self.errors = 0
        self.max_poll_gap = 0.0

    def _poll(self, conn) -> None:
        for (pid, query_start, waited, wait_event, app, query,
             holder_pid, holder_app, holder_state, holder_xact, holder_query, holder_addr) in conn.execute(text(self.WAITS)):
            key = (pid, str(query_start))
            event = self.events.get(key)
            if event is None:
                event = self.events[key] = {
                    "waiter_pid": pid, "waiter_app": app, "wait_event": wait_event, "waiter_query": query,
                    "first_seen_s": round(time.time() - self.started, 2),
                    "at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "max_wait_s": 0.0, "holders": {}}
            event["max_wait_s"] = max(event["max_wait_s"], round(float(waited or 0), 3))
            event["last_seen_s"] = round(time.time() - self.started, 2)
            if holder_pid is not None:
                holder = event["holders"].setdefault(str(holder_pid), {
                    "pid": holder_pid, "application_name": holder_app, "client": holder_addr, "state": holder_state,
                    "xact_age_s": 0.0, "query": holder_query})
                if float(holder_xact or 0) >= holder["xact_age_s"]:
                    holder.update(state=holder_state, query=holder_query, xact_age_s=round(float(holder_xact or 0), 3))

    def run(self):
        from app.db.session import engine
        last, registry_at = time.time(), 0.0
        while not self.stop_event.is_set():
            try:
                with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                    while not self.stop_event.is_set():
                        started = time.time()
                        self.max_poll_gap = max(self.max_poll_gap, started - last)
                        last = started
                        if conn.execute(text(self.WAITERS_ONLY)).scalar():
                            self._poll(conn)
                        if started - registry_at >= 1.0:
                            for pid, app in conn.execute(text(self.REGISTRY)):
                                names = self.registry.setdefault(str(pid), [])
                                if app not in names:
                                    names.append(app)
                            registry_at = started
                        self.polls += 1
                        self.stop_event.wait(max(0.0, LOCK_POLL_SECONDS - (time.time() - started)))
            except Exception:  # noqa: BLE001 — výpadek spojení: znovu připojit, měření nesmí shodit scénář
                self.errors += 1
                self.stop_event.wait(0.2)

    def finish(self) -> dict:
        self.stop_event.set()
        self.join(timeout=15)
        recorded = [dict(event, holders=list(event["holders"].values()))
                    for event in self.events.values() if event["max_wait_s"] >= LOCK_RECORD_S]
        reported = [event for event in recorded if event["max_wait_s"] > LOCK_REPORT_S]
        return {
            "poll_seconds": LOCK_POLL_SECONDS, "polls": self.polls, "errors": self.errors,
            "max_poll_gap_s": round(self.max_poll_gap, 3), "record_from_s": LOCK_RECORD_S,
            "waits_seen": len(self.events), "waits_over_500ms": len(reported),
            "waits_over_500ms_without_holder": sum(1 for event in reported if not event["holders"]),
            "events": sorted(recorded, key=lambda event: -event["max_wait_s"])[:200],
            "pid_registry": self.registry,
        }


class Sampler(threading.Thread):
    """Vzorky stavu vlastním spojením. Každou 1 s (8A-SCALE-1F): souběh proti rozpočtům, čekání na zámek, spojení
    k DB, transakce nečinné déle než IDLE_IN_TX_MS a obsazenost executorů (Redis). Každých HEAVY_EVERY s navíc
    fronta (otevřené operace, položky) a prodejny se způsobilou prací (skip-scan indexu, ne průchod frontou)."""
    FIELDS = ("t", "open_ops", "waiting_ops", "queued_items", "oldest_open_s", "active_total", "active_provider",
              "active_store", "active_gateway", "active_device", "lock_waits_over_1s", "longest_lock_wait_s", "db_connections",
              "idle_in_tx", "exec_busy", "exec_capacity", "eligible_stores", "remaining_ops", "idle_in_tx_delivery")
    # Původce nečinné transakce = application_name spojení (app.db.session.application_name), viz idle_origin().
    LIGHT = f"""
        SELECT a.total, a.p, a.st, a.g, a.d, l.n, l.longest,
               (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()),
               (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'
                  AND clock_timestamp() - state_change > make_interval(secs => {IDLE_IN_TX_MS} / 1000.0))
        FROM (SELECT count(*) AS total, COALESCE(max(p), 0) AS p, COALESCE(max(st), 0) AS st, COALESCE(max(g), 0) AS g,
                     COALESCE(max(d), 0) AS d
              FROM (SELECT count(*) OVER (PARTITION BY provider_connection_id) p, count(*) OVER (PARTITION BY store_id) st,
                           count(*) OVER (PARTITION BY gateway_id) g, count(*) OVER (PARTITION BY device_id) d
                    FROM hardware_operations WHERE lease_expires_at > now()) x) a,
             (SELECT count(*) AS n, COALESCE(max(extract(epoch FROM now() - state_change)), 0) AS longest
              FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND now() - state_change > interval '1 second') l"""
    HEAVY = f"""
        SELECT (SELECT count(*) FROM hardware_operations WHERE status IN {OPEN}),
               (SELECT count(*) FROM hardware_operations WHERE status IN {WAITING}),
               (SELECT count(*) FROM esl_update_job_items WHERE status IN ('QUEUED', 'PROCESSING')),
               (SELECT COALESCE(extract(epoch FROM now() - min(created_at)), 0) FROM hardware_operations WHERE status IN {OPEN})"""

    def __init__(self, path: str):
        super().__init__(daemon=True)
        self.path, self.stop_event, self.rows, self.errors = path, threading.Event(), [], 0
        self.waiters: dict = {}                            # na co se čekalo déle než 1 s: (zámek, začátek dotazu) -> nejdelší čekání
        self.eligible: list = []                           # [(t, {prodejny se způsobilou prací})] po HEAVY_EVERY s
        self.idle: dict = {}                               # "služba: poslední příkaz" -> [počet vzorků, nejdelší nečinnost s]
        self.idle_by_origin: dict = {}                     # původce (idle_origin) -> [vzorků s ním, nejdelší nečinnost s]
        self.holders: dict = {}                            # držitel zámku při čekání > 0,5 s -> počty a nejdelší hodnoty
        self.names: dict = {}                              # adresa klienta -> jméno kontejneru (reverzní DNS sítě stacku)
        self.started = time.time()
        self.locks = LockMonitor(self.started)
        # ADR 8A-SCALE-2F/17: po prodejnách za každý těžký vzorek (vstup no_starved_store), vedle <tag>-samples.csv
        self.eligibility_path = path.replace("-samples.csv", "-eligibility.csv")
        self.eligibility_samples = 0
        # Harness po 3. běhu: krok byl 6–14 s (vazba na tiky smyčky pod zátěží DB) -> vlastní vlákno, pevný krok 5 s.
        self.eligibility = EligibilitySampler(self.eligibility_path, self.stop_event)

    def start(self):
        self.locks.start()
        self.eligibility.start()
        super().start()

    def _service(self, addr) -> str:
        if addr not in self.names:
            try:
                import socket
                self.names[addr] = socket.gethostbyaddr(addr)[0].split(".")[0].replace("esl-scale-", "")
            except Exception:  # noqa: BLE001
                self.names[addr] = str(addr)
        return self.names[addr]

    def _executors(self) -> tuple[int, int]:
        """Součet {busy, capacity} přes workery s poolem vláken (klíče s TTL 5 s; výpadek Redisu = 0, 0)."""
        try:
            from app.services import dispatch_signal
            client = dispatch_signal._redis()
            busy = capacity = 0
            for key in client.scan_iter(match="esl:executor:gauge:*", count=100):
                raw = client.get(key)
                if raw:
                    gauge = json.loads(raw)
                    busy, capacity = busy + int(gauge.get("busy", 0)), capacity + int(gauge.get("capacity", 0))
            return busy, capacity
        except Exception:  # noqa: BLE001
            return 0, 0

    def _write_eligibility(self, writer, handle, sample) -> None:
        """Řádek `*` = značka vzorku (součty), pak prodejny s aspoň jednou QUEUED operací (ADR 2F/17)."""
        at, rows = sample
        due = lambda value: "" if value is None else f"{value:.3f}"  # noqa: E731
        oldest = min((row[3] for row in rows if row[3] is not None), default=None)
        writer.writerow([self.eligibility_samples, f"{at:.3f}", "*", sum(r[1] for r in rows), sum(r[2] for r in rows), due(oldest)])
        writer.writerows([self.eligibility_samples, f"{at:.3f}", store, eligible, queued, due(first)]
                         for store, eligible, queued, first in sorted(rows))
        handle.flush()
        self.eligibility_samples += 1

    def run(self):
        from app.db.session import SessionLocal
        from perf import scale_metrics
        heavy, tick = [0, 0, 0, 0.0], 0
        eligible_count = 0
        with SessionLocal() as db, open(self.path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(self.FIELDS)
            while not self.stop_event.is_set():
                loop_started = time.time()
                try:
                    if tick % HEAVY_EVERY == 0:
                        heavy = list(db.execute(text(self.HEAVY)).one())
                        stores = scale_metrics.eligible_stores(db)
                        self.eligible.append((round(time.time() - self.started, 1), stores))
                        eligible_count = len(stores)
                        # způsobilost po prodejnách: EligibilitySampler (vlastní vlákno a spojení, pevný krok)
                    light = db.execute(text(self.LIGHT)).one()
                    if light[5]:
                        for kind, query, waited in db.execute(text(r"""
                                SELECT wait_event, left(regexp_replace(query, '\s+', ' ', 'g'), 140), extract(epoch FROM now() - state_change)
                                FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND now() - state_change > interval '1 second'""")):
                            key = f"{kind}: {query}"
                            self.waiters[key] = max(self.waiters.get(key, 0), round(float(waited), 1))
                    # Kdo blokuje čekání na zámek delší než 0,5 s: původce (application_name), stav, stáří
                    # transakce a poslední příkaz DRŽITELE (pg_blocking_pids) — log PostgreSQL dává jen jeho PID.
                    for waiting, holder_app, holder_state, xact_s, holder_query, waited in db.execute(text(r"""
                            SELECT left(regexp_replace(w.query, '\s+', ' ', 'g'), 80), b.application_name, b.state,
                                   extract(epoch FROM clock_timestamp() - b.xact_start),
                                   left(regexp_replace(b.query, '\s+', ' ', 'g'), 160), extract(epoch FROM now() - w.state_change)
                            FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS blocker(pid)
                            JOIN pg_stat_activity b ON b.pid = blocker.pid
                            WHERE w.wait_event_type = 'Lock' AND now() - w.state_change > interval '500 milliseconds'""")):
                        key = f"{holder_app or '?'} [{holder_state}] {holder_query} <- {waiting}"
                        seen = self.holders.setdefault(key, {"samples": 0, "max_wait_s": 0.0, "max_holder_xact_s": 0.0,
                                                             "at": round(time.time() - self.started, 1)})
                        seen["samples"] += 1
                        seen["max_wait_s"] = max(seen["max_wait_s"], round(float(waited), 2))
                        seen["max_holder_xact_s"] = max(seen["max_holder_xact_s"], round(float(xact_s or 0), 2))
                    idle_delivery = 0
                    if light[8]:
                        # Kdo je nečinný v transakci déle než mez: původce (application_name), kontejner (adresa
                        # klienta) a poslední příkaz. Do tvrdého kritéria jen původce „delivery“ (idle_origin).
                        origins: set = set()
                        for app_name, addr, query, idle in db.execute(text(rf"""
                                SELECT application_name, host(client_addr), left(regexp_replace(query, '\s+', ' ', 'g'), 110),
                                       extract(epoch FROM clock_timestamp() - state_change)
                                FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'
                                  AND clock_timestamp() - state_change > make_interval(secs => {IDLE_IN_TX_MS} / 1000.0)""")):
                            origin = idle_origin(app_name)
                            idle_delivery += origin == "delivery"
                            key = f"{app_name or '?'} ({self._service(addr)}): {query}"
                            seen = self.idle.setdefault(key, [0, 0.0])
                            seen[0], seen[1] = seen[0] + 1, max(seen[1], round(float(idle), 2))
                            by_origin = self.idle_by_origin.setdefault(origin, [0, 0.0])
                            by_origin[0] += origin not in origins  # vzorků (ticků), ve kterých se původce objevil
                            by_origin[1] = max(by_origin[1], round(float(idle), 2))
                            origins.add(origin)
                    db.rollback()
                    busy, capacity = self._executors()
                    remaining = int(heavy[0]) + int(heavy[1])
                    row = [*heavy, *light[:9], busy, capacity, eligible_count, remaining, idle_delivery]
                    values = [round(time.time() - self.started, 1)] + [
                        int(value) if isinstance(value, int) else round(float(value or 0), 1) for value in row]
                    self.rows.append(values)
                    writer.writerow(values)
                    handle.flush()
                except Exception:  # noqa: BLE001 — výpadek spojení (S4 se DB netýká, ale měření nesmí shodit scénář)
                    self.errors += 1
                    db.rollback()
                tick += 1
                self.stop_event.wait(max(0.05, SAMPLE_SECONDS - (time.time() - loop_started)))

    def finish(self) -> dict:
        self.stop_event.set()
        self.join(timeout=15)
        column = lambda name: [row[self.FIELDS.index(name)] for row in self.rows] or [0]  # noqa: E731
        return {
            "samples": len(self.rows), "sampler_errors": self.errors, "sample_seconds": SAMPLE_SECONDS,
            "peak_active": {key: max(column(f"active_{key}")) for key in ("total", "provider", "store", "gateway", "device")},
            "lock_wait_samples_over_1s": sum(1 for value in column("lock_waits_over_1s") if value),
            "longest_lock_wait_s": max(column("longest_lock_wait_s")), "max_db_connections": max(column("db_connections")),
            "max_open_ops": max(column("open_ops")), "max_oldest_open_s": max(column("oldest_open_s")),
            "max_waiting_ops": max(column("waiting_ops")), "lock_waiters_over_1s": self.waiters,
            "idle_in_tx_samples": sum(1 for value in column("idle_in_tx") if value), "idle_in_tx_max": max(column("idle_in_tx")),
            "idle_in_tx_threshold_ms": IDLE_IN_TX_MS,
            "idle_in_tx_delivery_samples": sum(1 for value in column("idle_in_tx_delivery") if value),
            "idle_in_tx_delivery_max": max(column("idle_in_tx_delivery")),
            "idle_in_tx_sessions": dict(sorted(self.idle.items(), key=lambda item: -item[1][0])[:20]),
            "idle_in_tx_by_origin": self.idle_by_origin,
            "lock_holders_over_500ms": self.holders,
            "lock_monitor": self.locks.finish(),
            "eligibility_step": self.eligibility.finish(),
        }


ELIGIBILITY_STEP_S = 5.0


class EligibilitySampler(threading.Thread):
    """Způsobilost po prodejnách (<tag>-eligibility.csv, ADR 2F/17 / 2F/18) ve VLASTNÍM vlákně a spojení s pevným krokem
    ELIGIBILITY_STEP_S podle hodin (ne podle tiků Sampleru, které se pod zátěží DB natahovaly na 1,2–2,5 s -> krok 6–14 s).
    Opožděný vzorek se pořídí hned a rozvrh pokračuje od něj (žádné dohánění). Krok a doba dotazu se zapisují do
    <tag>-eligibility-step.json (medián, p95, max) a do výsledku scénáře (sampler.eligibility_step)."""

    def __init__(self, path: str, stop_event: threading.Event):
        super().__init__(daemon=True)
        self.path, self.stop_event, self.eligibility_samples, self.errors = path, stop_event, 0, 0
        self.times: list = []
        self.query_ms: list = []

    def run(self):
        from app.db.session import SessionLocal
        from perf import scale_metrics
        next_at = time.time()
        with SessionLocal() as db, open(self.path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(scale_metrics.ELIGIBILITY_FIELDS)
            while not self.stop_event.is_set():
                started = time.time()
                try:
                    sample = scale_metrics.eligibility_by_store(db)
                    db.rollback()
                    self.query_ms.append((time.time() - started) * 1000)
                    self.times.append(sample[0])
                    Sampler._write_eligibility(self, writer, handle, sample)
                except Exception:  # noqa: BLE001 — výpadek spojení nesmí shodit scénář; mezera se ukáže v kroku
                    self.errors += 1
                    db.rollback()
                next_at = max(next_at + ELIGIBILITY_STEP_S, time.time())
                self.stop_event.wait(max(0.0, next_at - time.time()))

    def finish(self) -> dict:
        self.stop_event.set()
        self.join(timeout=15)
        steps = [b - a for a, b in zip(self.times, self.times[1:])]
        stats = lambda values: ({"median": round(statistics.median(values), 3), "p95": round(sorted(values)[int(0.95 * (len(values) - 1))], 3),  # noqa: E731
                                 "max": round(max(values), 3)} if values else None)
        result = {"samples": len(self.times), "errors": self.errors, "target_step_s": ELIGIBILITY_STEP_S,
                  "step_s": stats(steps), "query_ms": stats(self.query_ms)}
        with open(self.path.replace("-eligibility.csv", "-eligibility-step.json"), "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=1)
        return result


# --- zátěž -------------------------------------------------------------------------------------------------

def tenant_of(db):
    return q(db, "SELECT id FROM tenants WHERE slug = 'scale-1'")[0][0]


def bootstrap(db, tenant_id) -> dict:
    """S1: update joby po 500 cenovkách pro všechna zařízení, odeslané do Celery (fronta updates)."""
    from app.services.esl_update_service import create_update_job, dispatch_update_jobs
    ids = [row[0] for row in q(db, "SELECT id FROM esl_devices WHERE tenant_id = :t ORDER BY store_id, id", t=tenant_id)]
    job_ids = []
    for start in range(0, len(ids), 500):
        job_ids.append(create_update_job(db, tenant_id=tenant_id, device_ids=ids[start:start + 500], requested_by=None,
                                         reason="SCALE_BOOTSTRAP", refresh=False).id)
    dispatch = dispatch_update_jobs(db, job_ids)
    return {"devices": len(ids), "jobs": len(job_ids), "dispatch": dispatch}


def change_prices(db, tenant_id, *, share: float, salt: int, stores=None) -> dict:
    """Změna základní ceny `share` produktů (+1,00 Kč) a propagace na cenovky stejnými funkcemi jako ERP sync:
    jeden update job na produkt, hromadný dispatch do Celery."""
    from app.services.esl_update_service import create_update_job, dispatch_update_jobs
    every = max(1, round(1 / share))
    products = [row[0] for row in q(db, "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS n FROM products "
                                        "WHERE tenant_id = :t) x WHERE n % :e = :s", t=tenant_id, e=every, s=salt % every)]
    db.execute(text("UPDATE products SET base_price = base_price + 1 WHERE id = ANY(:ids)"), {"ids": products})
    db.execute(text("UPDATE promotions SET promo_price = promo_price + 1 WHERE product_id = ANY(:ids)"), {"ids": products})
    db.commit()
    by_product: dict = {}
    for product_id, device_id in q(db, "SELECT assigned_product_id, id FROM esl_devices WHERE tenant_id = :t "
                                       "AND assigned_product_id = ANY(:ids) ORDER BY id", t=tenant_id, ids=products):
        by_product.setdefault(product_id, []).append(device_id)
    job_ids = []
    for product_id, device_ids in by_product.items():
        job_ids.append(create_update_job(db, tenant_id=tenant_id, device_ids=device_ids, requested_by=None, reason="ERP_SYNC",
                                         commit=False).id)
    db.commit()
    dispatch = dispatch_update_jobs(db, job_ids)
    return {"products": len(products), "devices": sum(len(v) for v in by_product.values()), "jobs": len(job_ids), "dispatch": dispatch}


def wait_done(db, since: datetime, *, timeout: float, exclude_stores=()) -> dict:
    """Čeká, až doběhne všechna práce scénáře: žádná položka QUEUED / PROCESSING a žádná operace v OPEN stavech
    (mimo vyjmenované prodejny). RETRY_WAIT / WAITING_CONNECTIVITY se nečeká — to je backoff a nedostupná trasa."""
    deadline, quiet = time.time() + timeout, 0
    excluded = list(exclude_stores)
    while time.time() < deadline:
        items, ops = q(db, f"""
            SELECT (SELECT count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id
                    JOIN esl_devices d ON d.id = i.esl_device_id
                    WHERE j.requested_at >= :s AND i.status IN ('QUEUED', 'PROCESSING') AND NOT (d.store_id = ANY(:x))),
                   (SELECT count(*) FROM hardware_operations WHERE status IN {OPEN} AND NOT (store_id = ANY(:x)))
        """, s=since, x=excluded)[0]
        quiet = quiet + 1 if items == 0 and ops == 0 else 0
        if quiet >= 3:
            return {"finished": True, "seconds": round((now() - since).total_seconds(), 1)}
        time.sleep(3)
    return {"finished": False, "seconds": round((now() - since).total_seconds(), 1), "left_items": items, "left_ops": ops}


# --- vyhodnocení -------------------------------------------------------------------------------------------

def invariants(db, since: datetime) -> dict:
    """Invarianty z DEV smoke (scripts/dev_smoke.py, §59) nad daty scénáře; každý musí být 0."""
    from app.core.config import settings
    from app.hardware.operations import normalized_failure_of
    all_open = "('QUEUED','DISPATCHING','SUBMITTED','ACCEPTED','WAITING_CONNECTIVITY','RETRY_WAIT','VERIFY_REQUIRED')"
    one = lambda sql, **params: q(db, sql, **params)[0][0]  # noqa: E731
    return {
        "duplicate_open_set_display": one(f"SELECT count(*) FROM (SELECT device_id FROM hardware_operations WHERE kind = 'SET_DISPLAY' "
                                          f"AND status IN {all_open} GROUP BY device_id HAVING count(*) > 1) x"),
        "expired_unrecovered_leases": one("SELECT count(*) FROM hardware_operations WHERE lease_expires_at < now() - make_interval(secs => :s)",
                                          s=3 * settings.HW_DISPATCH_TICK_SECONDS),
        "sends_through_open_circuit": one(
            "SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_circuits c ON "
            "((c.scope_type = 'GATEWAY' AND a.gateway_id = c.gateway_id) OR (c.scope_type = 'STORE' AND a.store_id = c.store_id "
            "AND a.provider_connection_id = c.provider_connection_id) OR (c.scope_type = 'PROVIDER_CONNECTION' AND "
            "a.provider_connection_id = c.provider_connection_id)) "
            "WHERE a.send_boundary_at > c.opened_at + interval '1 second' "
            "AND a.send_boundary_at < c.opened_at + make_interval(secs => :open)",
            open=settings.HW_CIRCUIT_OPEN_SECONDS),
        # 8A-SCALE-1F (sekce 8): invariant výše má toleranci 1 s; odeslání do 1 s po otevření se uvádí zvlášť (informativně).
        "open_attempts_older_than_lease": one(
            "SELECT count(*) FROM hardware_operation_attempts WHERE finished_at IS NULL AND started_at < now() - make_interval(secs => :s)",
            s=150.0),
        "parked_operations_with_active_lease": one("SELECT count(*) FROM hardware_operations WHERE status = 'WAITING_CONNECTIVITY' "
                                                   "AND next_attempt_at IS NULL AND lease_expires_at > now()"),
        "terminal_operations_with_lease": one("SELECT count(*) FROM hardware_operations WHERE finished_at IS NOT NULL AND lease_token IS NOT NULL"),
        "duplicate_physical_submits": one(
            "SELECT count(*) FROM (SELECT operation_id, generation FROM hardware_operation_attempts WHERE attempt_kind = 'SUBMIT' "
            "AND outcome_class IN ('ACCEPTED', 'CONFIRMED') AND started_at > :t GROUP BY 1, 2 HAVING count(*) > 1) x", t=since),
        "unfinished_attempts_of_finished_operations": one(
            "SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id "
            "WHERE a.finished_at IS NULL AND o.finished_at IS NOT NULL AND a.started_at > :t", t=since),
        "failed_or_expired_without_normalized_failure": sum(
            row.n for row in q(db, "SELECT failure_class, failure_code, status, count(*) AS n FROM hardware_operations "
                                   "WHERE status IN ('FAILED', 'EXPIRED') GROUP BY 1, 2, 3")
            if normalized_failure_of(row.failure_class, row.failure_code, status=row.status) is None),
    }


def first_eligible_offsets(eligible_samples) -> dict:
    """Prodejna -> s od začátku vzorkování, kdy byla poprvé ve vzorku způsobilých prodejen (definice 3.3,
    scale_metrics.ELIGIBLE_STORES; vzorek po HEAVY_EVERY s, okamžik je tedy nejvýš o ten interval pozdější)."""
    first: dict = {}
    for offset, stores in eligible_samples or ():
        for store in stores:
            first.setdefault(str(store), float(offset))
    return first


def starved_windows(work: dict, finished: dict, windows: int, since: datetime, first_eligible: dict | None = None) -> tuple:
    """Okna (prodejna, minuta), kdy prodejna po celé okno měla práci a nedokončila se v něm žádná její operace.
    `work` = prodejna -> časy dokončení její práce, `finished` = prodejna -> indexy oken s dokončenou operací.
    S `first_eligible` (prodejna -> datetime, 8A-SCALE-2F ADR 2F/15) má prodejna práci až od chvíle, kdy měla
    poprvé způsobilou operaci podle definice 3.3: okno začínající dřív se nepočítá a prodejna, která způsobilá
    nebyla nikdy, nemá žádné okno. Bez něj (None) jako dřív od začátku scénáře. Vrací (počet oken, prodejna -> počet)."""
    starved, worst = 0, {}
    for store_id, done_times in work.items():
        last = max(done_times)
        start = since
        if first_eligible is not None:
            start = first_eligible.get(str(store_id))
            if start is None:
                continue
        for window in range(windows):
            begin = since + timedelta(seconds=60 * window)
            if begin < start:
                continue
            if last >= begin + timedelta(seconds=60) and window not in finished.get(store_id, ()):
                starved += 1
                worst[str(store_id)] = worst.get(str(store_id), 0) + 1
    return starved, worst


def starvation(db, since: datetime, until: datetime, exclude_stores=(), eligible_samples=None) -> dict:
    """Prodejna „hladoví“ v okně 60 s, když v něm po celou dobu měla práci scénáře (položku, která se později
    úspěšně dokončila) a přitom se v okně nedokončila ŽÁDNÁ její operace. Vrací počet takových (prodejna, okno).
    8A-SCALE-2F (ADR 2F/15): práci má prodejna až od první způsobilé operace (definice 3.3, vzorky `eligible_samples`
    vzorkovače); původní počet od začátku scénáře se vrací vedle (`..._from_scenario_start`)."""
    excluded = set(exclude_stores)
    work: dict = {}
    first_try: dict = {}                                   # totéž jen z položek hotových napoprvé (bez čekání na opakování)
    for store_id, done, attempts in q(db, """
            SELECT d.store_id, COALESCE(i.completed_at, i.updated_at), i.attempts FROM esl_update_job_items i
            JOIN esl_update_jobs j ON j.id = i.job_id JOIN esl_devices d ON d.id = i.esl_device_id
            WHERE j.requested_at >= :s AND i.status = 'SUCCESS'""", s=since):
        if store_id not in excluded:
            work.setdefault(store_id, []).append(done)
            if (attempts or 0) <= 1:
                first_try.setdefault(store_id, []).append(done)
    finished: dict = {}
    for store_id, at in q(db, "SELECT store_id, finished_at FROM hardware_operations WHERE finished_at >= :s", s=since):
        finished.setdefault(store_id, set()).add(int((at - since).total_seconds() // 60))
    windows = max(0, int((until - since).total_seconds() // 60))
    raw, raw_worst = starved_windows(work, finished, windows, since)
    first_offsets = first_eligible_offsets(eligible_samples) if eligible_samples else None
    first_eligible = ({store: since + timedelta(seconds=offset) for store, offset in first_offsets.items()}
                      if first_offsets is not None else None)
    starved, worst = starved_windows(work, finished, windows, since, first_eligible)
    starved_first_try, _ = starved_windows(first_try, finished, windows, since, first_eligible)
    return {"windows": windows, "stores_with_work": len(work), "starved_store_windows": starved,
            "starved_store_windows_first_attempt_work": starved_first_try,
            "starved_stores": len(worst), "longest_starvation_windows": max(worst.values(), default=0),
            "work_from": "first_eligible_operation" if first_eligible is not None else "scenario_start",
            "stores_never_eligible": (sum(1 for store in work if str(store) not in first_offsets)
                                      if first_offsets is not None else None),
            "store_first_eligible_s": first_offsets,
            "starved_store_windows_from_scenario_start": raw, "starved_stores_from_scenario_start": len(raw_worst),
            "longest_starvation_windows_from_scenario_start": max(raw_worst.values(), default=0)}


def evaluate(db, since: datetime, until: datetime, sampler_summary: dict, exclude_stores=(), sampler=None) -> dict:
    from app.core.config import settings
    from perf import scale_metrics
    seconds = max(1.0, (until - since).total_seconds())
    by_status = dict(q(db, "SELECT status, count(*) FROM hardware_operations WHERE created_at >= :s GROUP BY 1", s=since))
    latency = q(db, """
        SELECT count(*), percentile_cont(0.5) WITHIN GROUP (ORDER BY x), percentile_cont(0.95) WITHIN GROUP (ORDER BY x),
               percentile_cont(0.99) WITHIN GROUP (ORDER BY x), max(x),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY y), percentile_cont(0.95) WITHIN GROUP (ORDER BY y)
        FROM (SELECT extract(epoch FROM o.finished_at - CAST(:s AS timestamptz)) AS x,
                     extract(epoch FROM o.finished_at - o.created_at) AS y
              FROM hardware_operations o WHERE o.created_at >= :s AND o.status = 'CONFIRMED') t""", s=since)[0]
    limits = {"total": settings.HW_DISPATCH_GLOBAL_LIMIT, "provider": settings.HW_DISPATCH_PROVIDER_LIMIT,
              "store": settings.HW_DISPATCH_STORE_LIMIT, "gateway": settings.HW_DISPATCH_GATEWAY_LIMIT, "device": 1}
    peak = sampler_summary["peak_active"]
    sizes = {row[0]: int(row[1]) for row in q(db, """
        SELECT relname, pg_total_relation_size(relid) FROM pg_catalog.pg_statio_user_tables
        ORDER BY pg_total_relation_size(relid) DESC LIMIT 14""")}
    rounded = lambda value: round(float(value), 2) if value is not None else None  # noqa: E731
    return {
        "since": since.isoformat(), "until": until.isoformat(), "seconds": round(seconds, 1),
        "operations_by_status": {str(k): v for k, v in by_status.items()},
        "confirmed": by_status.get("CONFIRMED", 0), "throughput_confirmed_per_s": round(by_status.get("CONFIRMED", 0) / seconds, 2),
        "change_to_confirmed_s": {"p50": rounded(latency[1]), "p95": rounded(latency[2]), "p99": rounded(latency[3]), "max": rounded(latency[4])},
        "operation_duration_s": {"p50": rounded(latency[5]), "p95": rounded(latency[6])},
        "budgets": {"limits": limits, "peak": peak, "within": all(peak[key] <= limits[key] for key in limits)},
        "invariants": invariants(db, since),
        "starvation": starvation(db, since, until, exclude_stores, sampler.eligible if sampler else None),
        # 8A-SCALE-1F: hladovění podle definice 3.3, první operace prodejen, využití rozpočtu, otevřené pokusy.
        "starvation_1f": scale_metrics.starvation(db, since, until, sampler.eligible if sampler else []),
        "first_operations": scale_metrics.first_operations(db, since),
        "utilization": scale_metrics.utilization(
            sampler.rows if sampler else [], Sampler.FIELDS, limit=limits["provider"],
            stores_total=scale_metrics.first_operations(db, since)["stores_with_work"]),
        "attempts": scale_metrics.open_attempts(db),
        "sends_within_1s_after_circuit_open": q(db, """
            SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_circuits c ON
            ((c.scope_type = 'GATEWAY' AND a.gateway_id = c.gateway_id) OR (c.scope_type = 'STORE' AND a.store_id = c.store_id
            AND a.provider_connection_id = c.provider_connection_id) OR (c.scope_type = 'PROVIDER_CONNECTION' AND
            a.provider_connection_id = c.provider_connection_id))
            WHERE a.send_boundary_at > c.opened_at AND a.send_boundary_at <= c.opened_at + interval '1 second'""")[0][0],
        "circuits": [{"scope": row[0], "state": row[1], "opened_at": row[2], "closed_at": row[3], "release_pending": row[4]}
                     for row in q(db, "SELECT scope_type, state, opened_at, closed_at, release_pending FROM hardware_circuits "
                                      "WHERE closed_at >= :s OR opened_at >= :s ORDER BY closed_at", s=since)],
        "sampler": sampler_summary,
        "db": {"size_bytes": int(q(db, "SELECT pg_database_size(current_database())")[0][0]),
               "wal_lsn": str(q(db, "SELECT pg_current_wal_lsn()")[0][0]), "largest_tables_bytes": sizes,
               "rows": {name: int(q(db, f"SELECT count(*) FROM {name}")[0][0]) for name in (
                   "hardware_operations", "hardware_operation_attempts", "esl_update_job_items", "esl_renders",
                   "rendered_artifacts", "audit_logs", "system_events", "shelf_price_history", "selling_price_history")}},
    }


# --- S6: API pod zátěží ------------------------------------------------------------------------------------

class ApiLoad(threading.Thread):
    """Jeden klient na endpoint, požadavky těsně po sobě po celou dobu scénáře (HTTP na backend:8000, role správce)."""

    def __init__(self, db, tenant_id):
        super().__init__(daemon=True)
        from app.core.security import create_access_token
        admin = q(db, "SELECT id FROM users WHERE tenant_id = :t LIMIT 1", t=tenant_id)[0][0]
        store = q(db, "SELECT id FROM stores WHERE tenant_id = :t ORDER BY name LIMIT 1", t=tenant_id)[0][0]
        self.headers = {"Authorization": f"Bearer {create_access_token(str(admin), str(tenant_id))}"}
        self.endpoints = {
            "dashboard_overview": "/api/dashboard/overview",
            "stores_list": "/api/stores/summary?limit=200",
            "esl_list_page": "/api/esl?limit=50&offset=1000",
            "store_detail": f"/api/stores/{store}/summary",
        }
        self.times: dict = {name: [] for name in self.endpoints}
        self.errors: dict = {name: 0 for name in self.endpoints}
        self.stop_event = threading.Event()

    def _client(self, name: str, path: str) -> None:
        while not self.stop_event.is_set():
            started = time.perf_counter()
            try:
                request = urllib.request.Request("http://backend:8000" + path, headers=self.headers)
                with urllib.request.urlopen(request, timeout=30) as response:
                    response.read()
                self.times[name].append((time.perf_counter() - started) * 1000)
            except Exception:  # noqa: BLE001
                self.errors[name] += 1
            self.stop_event.wait(0.2)

    def run(self):
        threads = [threading.Thread(target=self._client, args=item, daemon=True) for item in self.endpoints.items()]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

    def finish(self) -> dict:
        self.stop_event.set()
        self.join(timeout=40)
        out = {}
        for name, values in self.times.items():
            ordered = sorted(values) or [0.0]
            pick = lambda p: round(ordered[min(len(ordered) - 1, int(len(ordered) * p))], 1)  # noqa: E731
            out[name] = {"requests": len(values), "errors": self.errors[name], "p50_ms": pick(0.5), "p95_ms": pick(0.95),
                         "p99_ms": pick(0.99), "max_ms": round(ordered[-1], 1)}
        return out


# --- scénáře -----------------------------------------------------------------------------------------------

# ADR 8A-SCALE-2F/17: pořadí dávek. dispatch_update_jobs řeže části (ESL_UPDATE_CHUNK_SIZE) z pořadí interleave_by_store;
# harness ve SVÉM procesu obalí tuto funkci a zapamatuje si položka -> (část, pozice). Aplikace se nemění, žádný dotaz navíc.
BATCHES: dict = {}


def record_batch_order() -> None:
    from app.core.config import settings
    from app.services import esl_update_service
    original = getattr(esl_update_service.interleave_by_store, "__wrapped__", esl_update_service.interleave_by_store)

    def recording(rows):
        ordered = original(rows)
        size = max(1, settings.ESL_UPDATE_CHUNK_SIZE)
        for index, (_job_id, item_id) in enumerate(ordered):
            BATCHES[str(item_id)] = (index // size, index % size)
        return ordered

    recording.__wrapped__ = original
    BATCHES.clear()
    esl_update_service.interleave_by_store = recording


def write_scenario_records(db, tag: str, size: int, since: datetime, until: datetime) -> dict:
    """ADR 8A-SCALE-2F/17: `<tag>-attempts.csv.gz` (začátky pokusů po prodejnách, vstup no_starved_store) a
    `<tag>-operations.csv.gz` (vznik každé operace scénáře: prodejna, část a pozice dávky, splatnost při vzniku)."""
    import gzip
    from app.hardware.operations import ENQUEUE_GRACE_SECONDS
    directory, stamp = results_dir(size), lambda value: "" if value is None else f"{float(value):.3f}"  # noqa: E731
    attempts = q(db, """SELECT extract(epoch FROM a.started_at), COALESCE(o.store_id, o.tenant_id)
                        FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id
                        WHERE a.started_at >= :s AND a.started_at <= :u ORDER BY a.started_at""", s=since, u=until)
    with gzip.open(os.path.join(directory, f"{tag}-attempts.csv.gz"), "wt", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("started_utc", "store_id"))
        writer.writerows((stamp(at), str(store)) for at, store in attempts)
    operations = q(db, """
        SELECT extract(epoch FROM o.created_at), COALESCE(o.store_id, o.tenant_id), i.item, extract(epoch FROM f.first),
               extract(epoch FROM o.finished_at), o.status
        FROM hardware_operations o
        LEFT JOIN (SELECT hardware_operation_id, min(id::text) AS item FROM esl_update_job_items
                   WHERE hardware_operation_id IS NOT NULL GROUP BY 1) i ON i.hardware_operation_id = o.id
        LEFT JOIN (SELECT operation_id, min(started_at) AS first FROM hardware_operation_attempts
                   WHERE started_at >= :s GROUP BY 1) f ON f.operation_id = o.id
        WHERE o.created_at >= :s AND o.created_at <= :u ORDER BY o.created_at""", s=since, u=until)
    # Prázdné batch_chunk / batch_pos = operace, jejíž položka jobu neprošla dispatch_update_jobs TOHOTO procesu (BATCHES
    # zná jen pořadí z record_batch_order). Legitimní případ (3. závazný běh, běh 1 S1: 3 856 operací, 36,6–82,6 s,
    # 69 prodejen): beat `reconcile-promotion-prices-every-minute` (app/worker.py) běžel 34–69 s po startu S1 souběžně
    # s bootstrapem a pro 2 138 zařízení promo produktů bez čekající položky založil vlastní joby
    # (esl_update_service.reconcile_promotion_prices, create_update_job reason PROMOTION_LIFECYCLE, dispatch ve workeru);
    # dalších 1 718 položek bootstrapu už v okamžiku dispatch nebylo QUEUED (dispatch items 248 282 z 250 000). Běh 2
    # (reconcile doběhl až po bootstrapu: skipped_pending 8 347) má všech 250 000 operací s dávkou.
    batched = 0
    with gzip.open(os.path.join(directory, f"{tag}-operations.csv.gz"), "wt", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("created_utc", "store_id", "batch_chunk", "batch_pos", "next_attempt_at_at_creation_utc",
                         "first_attempt_utc", "finished_utc", "status"))
        for created, store, item, first, finished, status in operations:
            chunk, position = BATCHES.get(str(item), ("", "")) if item else ("", "")
            batched += chunk != ""
            # splatnost při vzniku = created_at + ENQUEUE_GRACE_SECONDS (hardware_operation_service: nová operace);
            # aplikace ji později přepisuje (odložení, pokus), v DB se původní hodnota neuchová — ODVOZENO, ne pozorováno.
            writer.writerow((stamp(created), str(store), chunk, position, stamp(float(created) + ENQUEUE_GRACE_SECONDS),
                             stamp(first), stamp(finished), status))
    return {"attempts": len(attempts), "operations": len(operations), "operations_with_batch": batched,
            "batched_items": len(BATCHES)}


def scenario_starvation(db, tag: str, size: int, since: datetime, until: datetime, pause_file: str | None) -> dict:
    """Soubory pokusů a vzniku operací, pak no_starved_store (ADR 2F/17) jen z uložených souborů."""
    from perf import scale_metrics
    records = write_scenario_records(db, tag, size, since, until)
    definition = scale_metrics.starvation_definition(os.environ.get("SCALE_GATE"))       # ADR 2F/18 od dalšího běhu
    result = scale_metrics.starvation_from_files(results_dir(size), tag, since.isoformat(), until.isoformat(), pause_file, definition)
    return {"starvation_2f17": result, "starvation_params": {"pause_file": pause_file}, "records": records}


def run_flow(db, tag: str, size: int, trigger, *, timeout: float, api: bool = False, pause_file: str | None = None) -> dict:

    tenant_id = tenant_of(db)
    sampler = Sampler(os.path.join(results_dir(size), f"{tag}-samples.csv"))
    sampler.start()
    load = ApiLoad(db, tenant_id) if api else None
    if load:
        load.start()
    record_batch_order()
    since = now()
    triggered = trigger(db, tenant_id)
    print(f"[scale] {tag}: spuštěno {json.dumps(triggered, default=str)}", flush=True)
    done = wait_done(db, since, timeout=timeout)
    # Operace zaparkované za přerušenou trasou (WAITING_CONNECTIVITY, typicky po výpadku v S4) se uvolňují samy
    # s nižší prioritou: scénář je hotový, až doběhnou i ony — bez zásahu, jen čekáním.
    parked_sql = "SELECT count(*) FROM hardware_operations WHERE created_at >= :s AND status = 'WAITING_CONNECTIVITY'"
    parked = q(db, parked_sql, s=since)[0][0]
    if parked:
        deadline, left = time.time() + timeout, parked
        while left and time.time() < deadline:
            time.sleep(3)
            left = q(db, parked_sql, s=since)[0][0]
        again = wait_done(db, since, timeout=timeout)
        done = {"finished": bool(again["finished"] and not left), "seconds": again["seconds"], "first_quiet_seconds": done["seconds"],
                "parked_at_first_quiet": parked, "parked_left": left}
    until = now()
    out = {"scenario": tag, "size": size, "triggered": triggered, "completion": done}
    if load:
        out["api"] = load.finish()
    out.update(evaluate(db, since, until, sampler.finish(), sampler=sampler))
    out.update(scenario_starvation(db, tag, size, since, until, pause_file))
    return out


def scenario_s3(db, size: int, salt: int, timeout: float) -> dict:
    """10 prodejen offline (simulátor), během výpadku změna cen 10 % produktů, pak návrat a dorovnání s náběhem."""
    from app.adapters.esl.registry import get_adapter
    tenant_id = tenant_of(db)
    sim = get_adapter("simulator")
    cid = q(db, "SELECT id FROM esl_provider_connections WHERE tenant_id = :t LIMIT 1", t=tenant_id)[0][0]
    stores = [row[0] for row in q(db, "SELECT id FROM stores WHERE tenant_id = :t ORDER BY name LIMIT 10", t=tenant_id)]
    sampler = Sampler(os.path.join(results_dir(size), "s3-samples.csv"))
    sampler.start()
    for store_id in stores:
        sim.set_store_online(cid, store_id, False)
    record_batch_order()
    since = now()
    triggered = change_prices(db, tenant_id, share=0.1, salt=salt)
    online_part = wait_done(db, since, timeout=timeout, exclude_stores=stores)
    during = dict(q(db, "SELECT status, count(*) FROM hardware_operations WHERE store_id = ANY(:s) AND created_at >= :t GROUP BY 1",
                    s=stores, t=since))
    health = dict(q(db, "SELECT health_status, count(*) FROM gateways WHERE store_id = ANY(:s) GROUP BY 1", s=stores))
    returned = now()
    for store_id in stores:
        sim.set_store_online(cid, store_id, True)
    deadline, left = time.time() + timeout, None
    while time.time() < deadline:
        left = q(db, f"SELECT count(*) FROM hardware_operations WHERE store_id = ANY(:s) AND created_at >= :t AND "
                     f"(status IN {OPEN} OR status = 'WAITING_CONNECTIVITY')", s=stores, t=since)[0][0]
        pending = q(db, "SELECT count(*) FROM esl_update_job_items i JOIN esl_devices d ON d.id = i.esl_device_id "
                        "JOIN esl_update_jobs j ON j.id = i.job_id WHERE d.store_id = ANY(:s) AND j.requested_at >= :t "
                        "AND i.status IN ('QUEUED', 'PROCESSING', 'RETRYING')", s=stores, t=since)[0][0]
        if left == 0 and pending == 0:
            break
        time.sleep(3)
    until = now()
    ramp = q(db, """SELECT date_trunc('second', finished_at) AS s, count(*) FROM hardware_operations
                    WHERE store_id = ANY(:s) AND finished_at >= :r AND status = 'CONFIRMED' GROUP BY 1 ORDER BY 1""", s=stores, r=returned)
    per_10s: dict = {}
    for at, count in ramp:
        bucket = int((at - returned).total_seconds() // 10) * 10
        per_10s[bucket] = per_10s.get(bucket, 0) + count
    out = {"scenario": "s3", "size": size, "offline_stores": len(stores), "triggered": triggered, "online_part": online_part,
           "offline_stores_ops_during_outage": {str(k): v for k, v in during.items()}, "offline_gateway_health": health,
           "catchup": {"finished": left == 0, "seconds": round((until - returned).total_seconds(), 1),
                       "confirmed_per_10s_after_return": per_10s},
           "left_after_return": left}
    out.update(evaluate(db, since, until, sampler.finish(), exclude_stores=stores, sampler=sampler))
    # ADR 2F/17: offline prodejny se z no_starved_store nevyjímají — nezpůsobilé je dělá definice (brána OFFLINE, circuit)
    out.update(scenario_starvation(db, "s3", size, since, until, None))
    out["offline_store_ids"] = [str(store_id) for store_id in stores]
    # 8A-SCALE-1F: po náběhu má dorovnání vracejících se prodejen využít volný rozpočet (sekce 4.2) — vzorky po návratu.
    back = (returned - since).total_seconds()
    col = {name: index for index, name in enumerate(Sampler.FIELDS)}
    out["catchup"]["samples_after_return"] = [
        [row[0] - round(back, 1), row[col["active_provider"]], row[col["waiting_ops"]]] for row in sampler.rows if row[0] >= back][:400]
    return out


def scenario_s7(db, size: int) -> dict:
    """Porovnání s pokladnou: CSV s cenou pokladny pro každou dvojici (prodejna, produkt) s cenovkou — 150 prodejen ×
    sortiment — se 150 záměrnými rozdíly; import produkční funkcí a tři běhy porovnání."""
    from app.services import pos_comparison_service, pos_price_source
    tenant_id = tenant_of(db)
    buffer = io.StringIO()
    buffer.write("store_external_id;ean;price;valid_from\n")
    pairs = q(db, """SELECT s.external_id, p.ean, max(d.desired_price) FROM esl_devices d JOIN stores s ON s.id = d.store_id
                     JOIN products p ON p.id = d.assigned_product_id WHERE d.tenant_id = :t AND d.desired_price IS NOT NULL
                     GROUP BY 1, 2 ORDER BY 1, 2""", t=tenant_id)
    stamp, seen = (now() - timedelta(minutes=5)).isoformat(), set()
    for store, ean, price in pairs:
        differs = store not in seen                       # první produkt každé prodejny: záměrně jiná cena
        seen.add(store)
        buffer.write(f"{store};{ean};{float(price) + (7 if differs else 0):.2f};{stamp}\n")
    data = buffer.getvalue().encode("utf-8")
    # 8A-SCALE-2F (§5, ADR 8A-SCALE-2F/6): JEDEN soubor celé sítě přes API backendu (proudem, po dávkách) — správce
    # tenantu nejdřív zvýší limit importu v konfiguraci zdroje, jak by to udělal provoz. Okamžiky začátku a konce nahrání
    # se zapisují pro kritérium paměti backendu (vzorky docker stats kroku s7). Odmítnutí souboru se zaznamená a import
    # pak proběhne po částech produkční funkcí (porovnání tak běží dál; kritérium jednoho souboru je FAIL).
    from app.core.config import settings
    from app.core.security import create_access_token
    admin = q(db, "SELECT id FROM users WHERE tenant_id = :t LIMIT 1", t=tenant_id)[0][0]
    db.rollback()
    headers = {"Authorization": f"Bearer {create_access_token(str(admin), str(tenant_id))}"}
    limit = max(settings.POS_IMPORT_MAX_BYTES, min(settings.POS_IMPORT_MAX_BYTES_CEILING, 4 * len(data)))

    def call(method: str, path: str, body: bytes, content_type: str) -> tuple[int, dict]:
        request = urllib.request.Request("http://backend:8000" + path, data=body, method=method,
                                         headers={**headers, "Content-Type": content_type})
        try:
            with urllib.request.urlopen(request, timeout=900) as response:
                return response.status, json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as error:
            return error.code, {"detail": error.read().decode("utf-8", "replace")[:500]}

    configured = call("PUT", "/api/pos/source", json.dumps({"kind": "CSV", "config": {"max_import_bytes": limit}}).encode(),
                      "application/json")
    whole_rejected, parts = None, [data]
    upload_started = now()
    started = time.perf_counter()
    status, body = call("POST", "/api/pos/prices/import", data, "text/csv")
    upload_finished = now()
    if status == 200:
        imported = body
    else:
        whole_rejected = {"status": status, "error": body.get("detail"), "csv_bytes": len(data), "limit_bytes": limit}
        budget = int(settings.POS_IMPORT_MAX_BYTES * 0.9)
        header, *lines = buffer.getvalue().splitlines(keepends=True)
        parts, current, current_store, current_bytes = [], [], None, len(header.encode())
        for line in lines:
            store = line.split(";", 1)[0]
            if store != current_store and current and current_bytes + len(line.encode()) > budget:
                parts.append("".join([header, *current]).encode("utf-8"))
                current, current_bytes = [], len(header.encode())
            current.append(line)
            current_bytes += len(line.encode())
            current_store = store
        parts.append("".join([header, *current]).encode("utf-8"))
        started = time.perf_counter()
        imported = {"rows_total": 0, "rows_inserted": 0, "rows_rejected": 0}
        for part in parts:
            result = pos_price_source.import_csv(db, tenant_id, part)
            for key in imported:
                imported[key] += result[key]
    import_s = time.perf_counter() - started
    runs = []
    for _ in range(3):
        started = time.perf_counter()
        result = pos_comparison_service.run_for_tenant(db, tenant_id, origin="MANUAL")
        runs.append({"wall_s": round(time.perf_counter() - started, 2), "statements": result.get("statements"),
                     "pairs_compared": result.get("pairs_compared"), "stores_compared": result.get("stores_compared"),
                     "differences_open": result.get("differences_open"), "counts": result.get("counts")})
    return {"scenario": "s7", "size": size, "csv_rows": len(pairs), "csv_bytes": len(data), "import_s": round(import_s, 2),
            "import": {k: imported[k] for k in ("rows_total", "rows_inserted", "rows_rejected")}, "runs": runs,
            "whole_file_rejected": whole_rejected, "import_parts": len(parts), "part_bytes_max": max(len(p) for p in parts),
            "via_api": True, "tenant_limit_bytes": limit, "limit_configured_status": configured[0],
            "upload_started": upload_started.isoformat(), "upload_finished": upload_finished.isoformat()}


# --- 8A-SCALE-2F §1: souhrny prodejen po doběhnutí scénáře odpovídají skutečnosti ---------------------------------

_SUMCHECK_DIRECT = """
WITH d AS (
    SELECT d.store_id, count(*) AS device_total,
           count(*) FILTER (WHERE d.display_sync_state = 'IN_SYNC') AS device_in_sync,
           count(*) FILTER (WHERE d.display_sync_state = 'PENDING') AS device_pending,
           count(*) FILTER (WHERE d.display_sync_state = 'UNCONFIRMED') AS device_unconfirmed,
           count(*) FILTER (WHERE d.display_sync_state = 'DRIFT') AS device_drift,
           count(*) FILTER (WHERE d.display_sync_state = 'FAILED') AS device_failed,
           count(*) FILTER (WHERE EXISTS (SELECT 1 FROM hardware_operations o WHERE o.device_id = d.id
                                          AND o.status = 'RETRY_WAIT' AND o.next_attempt_at IS NOT NULL)) AS device_backoff
    FROM esl_devices d WHERE d.tenant_id = :t AND d.store_id IS NOT NULL GROUP BY d.store_id
), g AS (
    SELECT store_id, count(*) AS gateways_total, count(*) FILTER (WHERE health_status = 'ONLINE') AS gateways_online,
           count(*) FILTER (WHERE health_status = 'OFFLINE') AS gateways_offline
    FROM gateways WHERE tenant_id = :t AND lifecycle_status = 'ACTIVE' GROUP BY store_id
), w AS (
    SELECT store_id, count(*) AS waiting_connectivity_ops FROM hardware_operations
    WHERE tenant_id = :t AND status = 'WAITING_CONNECTIVITY' GROUP BY store_id
)
SELECT s.id AS store_id, COALESCE(d.device_total, 0), COALESCE(d.device_in_sync, 0), COALESCE(d.device_pending, 0),
       COALESCE(d.device_unconfirmed, 0), COALESCE(d.device_drift, 0), COALESCE(d.device_failed, 0),
       COALESCE(d.device_backoff, 0), COALESCE(g.gateways_total, 0), COALESCE(g.gateways_online, 0),
       COALESCE(g.gateways_offline, 0), COALESCE(w.waiting_connectivity_ops, 0)
FROM stores s LEFT JOIN d ON d.store_id = s.id LEFT JOIN g ON g.store_id = s.id LEFT JOIN w ON w.store_id = s.id
WHERE s.tenant_id = :t
"""
_SUMCHECK_COUNTERS = ("device_total", "device_in_sync", "device_pending", "device_unconfirmed", "device_drift",
                      "device_failed", "device_backoff", "gateways_total", "gateways_online", "gateways_offline",
                      "waiting_connectivity_ops")


def scenario_sumcheck(db, size: int, flow: str, attempts: int = 4, wait_s: float = 300.0) -> dict:
    """Po doběhnutí toku `flow` (S1 / S2 / S9): počká na průchod přepočtu, který začal po konci toku, a v JEDNOM snímku
    (REPEATABLE READ) porovná řádky souhrnu všech prodejen s čítači spočtenými přímo z tabulek (nezávislé SQL; čítač
    „čekající aktualizace“ kanonickou definicí). Nesouhlas může způsobit jen změna mezi přepočtem a kontrolou (poll):
    pak se počká na další průchod, nejvýš `attempts` pokusů. PASS = některý pokus bez rozdílu."""
    from sqlalchemy import func, select

    from app.models.esl import ESLDevice
    from app.services import store_summary_service
    tenant_id = tenant_of(db)
    with open(os.path.join(results_dir(size), f"{flow}.json"), encoding="utf-8") as handle:
        until = datetime.fromisoformat(json.load(handle)["until"])
    started, history, after = time.monotonic(), [], until
    for attempt in range(1, attempts + 1):
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            oldest = q(db, "SELECT min(computed_at) FROM store_operational_summary WHERE tenant_id = :t AND store_id IS NOT NULL",
                       t=tenant_id)[0][0]
            db.rollback()
            if oldest is not None and oldest > after:
                break
            time.sleep(5)
        else:
            history.append({"attempt": attempt, "error": f"přepočet po {after.isoformat()} nedoběhl do {wait_s:.0f} s"})
            break
        db.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        summary = {row[0]: row for row in q(db, f"SELECT store_id, computed_at, {', '.join(_SUMCHECK_COUNTERS)}, "
                                                "device_pending_update FROM store_operational_summary "
                                                "WHERE tenant_id = :t AND store_id IS NOT NULL", t=tenant_id)}
        direct = {row[0]: row[1:] for row in q(db, _SUMCHECK_DIRECT, t=tenant_id)}
        pending = dict(db.execute(select(ESLDevice.store_id, func.count()).where(
            ESLDevice.tenant_id == tenant_id, store_summary_service.has_pending_update(now())).group_by(ESLDevice.store_id)).all())
        checked_at = now()
        db.rollback()
        mismatches = []
        for store_id, values in direct.items():
            row = summary.get(store_id)
            expected = {**dict(zip(_SUMCHECK_COUNTERS, values)), "device_pending_update": pending.get(store_id, 0)}
            got = dict(zip((*_SUMCHECK_COUNTERS, "device_pending_update"), row[2:])) if row else None
            if got != expected:
                mismatches.append({"store_id": str(store_id), "summary": got, "direct": expected,
                                   "computed_at": row[1].isoformat() if row else None})
        history.append({"attempt": attempt, "stores": len(direct), "mismatches": len(mismatches),
                        "first": mismatches[:5], "checked_at": checked_at.isoformat()})
        if not mismatches:
            break
        after = checked_at
    return {"scenario": "sumcheck", "flow": flow, "size": size, "matched": bool(history) and history[-1].get("mismatches") == 0,
            "attempts": history, "counters": [*_SUMCHECK_COUNTERS, "device_pending_update"],
            "waited_s": round(time.monotonic() - started, 1)}


def scenario_s8(db, size: int) -> dict:
    from app.services import store_summary_service
    walls, skipped = [], 0
    for _ in range(12):
        db.rollback()
        started = time.perf_counter()
        outcome = store_summary_service.recompute(db)
        if "skipped" in outcome:
            skipped += 1                                   # souběh s beatem se nepočítá
        else:
            walls.append((time.perf_counter() - started) * 1000)
        time.sleep(1)
    aggregation = q(db, "SELECT max(compute_duration_ms), count(*) FROM store_operational_summary")[0]
    ordered = sorted(walls) or [0.0]
    return {"scenario": "s8", "size": size, "runs": len(walls), "skipped_overlap": skipped,
            "recompute_ms": {"median": round(statistics.median(ordered), 1), "max": round(ordered[-1], 1)},
            "aggregation_ms_max": aggregation[0], "summary_rows": aggregation[1],
            "devices": q(db, "SELECT count(*) FROM esl_devices")[0][0]}


# --- 8A-SCALE-1G: sondy pollu, retence a paměti simulátoru (po scénářích S1–S8) -----------------------------------

def scenario_pollprobe(db, size: int) -> dict:
    """Počet SQL příkazů HROMADNÉ cesty pollu na jednu gateway (nejmenší a největší gateway plánu). Příkazy zařízení,
    která jdou cestou po zařízení (změna, trvale selhávající cenovka), se počítají zvlášť — při 100 000 cenovkách má
    skoro každá gateway aspoň jedno takové zařízení, takže „čistá“ gateway nemusí existovat. Každá gateway se přečte
    dvakrát; měří se druhé čtení."""
    from app import worker
    from app.db.session import engine
    from app.services import gateway_poll
    from perf.dispatcher import SqlCount

    class _Lock:
        def extend(self):
            return True

    tenant = tenant_of(db)
    groups = sorted((g for g in gateway_poll.plan(db) if g.tenant_id == tenant and g.gateway_id is not None),
                    key=lambda g: g.devices)
    measured = []
    for group in (groups[:1] + groups[-1:]) if groups else []:
        for _ in range(2):
            result = {k: 0 for k in ("devices_checked", "gateways", "bulk_calls", "bulk_quiet", "bulk_written",
                                     "per_device", "errors")}
            spent = [0]
            with SqlCount(engine) as counter:
                def _counted(fn, _counter=counter):
                    def run(*args, **kwargs):
                        before = _counter.count
                        try:
                            return fn(*args, **kwargs)
                        finally:
                            spent[0] += _counter.count - before
                    return run

                # Cesta po zařízení i po částech (8A-SCALE-1G/10) se počítá zvlášť od příkazů gateway.
                paths = gateway_poll._PollPaths(_counted(worker.poll_one_device), _counted(worker.poll_observed_devices))
                gateway_poll._poll_group(group, result, {}, paths, gateway_poll._LockKeeper(_Lock(), 10 ** 6))
        measured.append({"gateway_id": str(group.gateway_id), "devices": group.devices,
                         "statements": counter.count - spent[0], "per_device_statements": spent[0],
                         "per_device": result["per_device"], "bulk_quiet": result["bulk_quiet"],
                         "bulk_inert": result.get("bulk_inert", 0), "errors": result["errors"]})
    return {"scenario": "pollprobe", "size": size, "groups": measured, "gateways_in_plan": len(groups),
            "devices_min_max": [groups[0].devices, groups[-1].devices] if groups else None}


_PROTECTED = ("shelf_price_history", "selling_price_history", "audit_logs")


def scenario_retention(db, size: int) -> dict:
    """Retence v bench stacku: vzorek dokončených operací (ne nejnovějších na zařízení) a jobů se zestárne o 400 dní,
    pak `data_retention_service.run(apply)`. Chráněné tabulky se nesmí změnit, mladší data zůstávají."""
    from app.services import data_retention_service

    tenant = tenant_of(db)
    count = lambda sql: q(db, sql, t=tenant)[0][0]  # noqa: E731
    protected_before = {t: count(f"SELECT count(*) FROM {t} WHERE tenant_id = :t") for t in _PROTECTED}
    db.execute(text("""UPDATE hardware_operations SET created_at = now() - interval '400 days', finished_at = now() - interval '400 days'
        WHERE id IN (SELECT o.id FROM hardware_operations o WHERE o.tenant_id = :t AND o.finished_at IS NOT NULL
                     AND EXISTS (SELECT 1 FROM hardware_operations n WHERE n.device_id = o.device_id AND n.kind = o.kind
                                 AND n.created_at > o.created_at) ORDER BY o.created_at LIMIT 2000)"""), {"t": tenant})
    db.execute(text("""UPDATE esl_update_jobs SET created_at = now() - interval '400 days'
        WHERE id IN (SELECT id FROM esl_update_jobs WHERE tenant_id = :t ORDER BY created_at LIMIT 200)"""), {"t": tenant})
    db.commit()
    young_sql = "SELECT count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at > now() - interval '90 days'"
    young_before = count(young_sql)
    started = time.perf_counter()
    report = data_retention_service.run(db, dry_run=False, tenant_id=tenant)
    seconds = round(time.perf_counter() - started, 1)
    protected_after = {t: count(f"SELECT count(*) FROM {t} WHERE tenant_id = :t") for t in _PROTECTED}
    young_after = count(young_sql)
    return {"scenario": "retention", "size": size, "seconds": seconds, "processed": report["processed"],
            "protected_before": protected_before, "protected_after": protected_after,
            "protected_unchanged": protected_before == protected_after,
            "young_operations_before": young_before, "young_operations_after": young_after, "young_kept": young_before == young_after,
            "tenant": report["tenants"].get(str(tenant))}


def scenario_redismem(db, size: int) -> dict:
    """Paměť stavu simulátoru v Redis: součet MEMORY USAGE všech klíčů simulátoru (stav zařízení, index, příznaky)."""
    from app.adapters.esl.simulator import _redis_client

    keys, total, batch = 0, 0, []

    def flush():
        nonlocal total
        pipe = _redis_client.pipeline(transaction=False)
        for key in batch:
            pipe.memory_usage(key, samples=0)
        total += sum(value or 0 for value in pipe.execute())
        batch.clear()

    for key in _redis_client.scan_iter(match="esl:simulator:*", count=2000):
        batch.append(key)
        keys += 1
        if len(batch) >= 2000:
            flush()
    if batch:
        flush()
    devices = q(db, "SELECT count(*) FROM esl_devices")[0][0]
    info = _redis_client.info("memory")
    per_device = total / max(1, devices)
    return {"scenario": "redismem", "size": size, "keys": keys, "bytes": total, "devices": devices,
            "bytes_per_device": round(per_device, 1), "projection_250k_bytes": round(per_device * 250_000),
            "redis_used_memory": info.get("used_memory"), "redis_used_memory_human": info.get("used_memory_human")}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=("s1", "s2", "s3", "s7", "s8", "pollprobe", "retention", "redismem", "sumcheck"))
    parser.add_argument("--flow", default=None, help="sumcheck: tok, po kterém se souhrny kontrolují (s1 / s2 / s9)")
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--tag", default=None, help="jméno výsledku (s2 se spouští i jako s4 / s5 / s6)")
    parser.add_argument("--salt", type=int, default=0, help="která část produktů se změní")
    parser.add_argument("--api", action="store_true", help="během scénáře zátěž API (S6)")
    parser.add_argument("--timeout", type=float, default=None)
    parser.add_argument("--starvation-pause-file", default=None,
                        help="ADR 2F/17: parametr scénáře — soubor s pauzou měření hladovění v adresáři výsledků (S4: s4_redis.txt)")
    args = parser.parse_args(argv)
    scale_guard.enforce()
    from app.db.session import SessionLocal
    db = SessionLocal()
    scale_guard.enforce(db)
    tag = args.tag or args.scenario
    timeout = args.timeout or (args.size / 8 + 1800)
    if args.scenario == "s1":
        out = run_flow(db, tag, args.size, bootstrap, timeout=timeout, api=args.api, pause_file=args.starvation_pause_file)
    elif args.scenario == "s2":
        out = run_flow(db, tag, args.size, lambda d, t: change_prices(d, t, share=0.2, salt=args.salt), timeout=timeout, api=args.api,
                       pause_file=args.starvation_pause_file)
    elif args.scenario == "s3":
        out = scenario_s3(db, args.size, args.salt, timeout)
    elif args.scenario == "s7":
        out = scenario_s7(db, args.size)
    elif args.scenario == "pollprobe":
        out = scenario_pollprobe(db, args.size)
    elif args.scenario == "retention":
        out = scenario_retention(db, args.size)
    elif args.scenario == "sumcheck":
        tag = args.tag or f"sumcheck-{args.flow}"
        out = scenario_sumcheck(db, args.size, args.flow)
    elif args.scenario == "redismem":
        tag = args.tag or "redis-memory"
        out = scenario_redismem(db, args.size)
    else:
        out = scenario_s8(db, args.size)
    db.close()
    path = os.path.join(results_dir(args.size), f"{tag}.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(out, handle, indent=1, default=str, ensure_ascii=False)
    brief = {k: out[k] for k in ("scenario", "completion", "throughput_confirmed_per_s", "seconds", "catchup", "runs", "recompute_ms",
                                 "groups", "processed", "protected_unchanged", "young_kept", "bytes", "bytes_per_device",
                                 "projection_250k_bytes", "matched", "attempts", "whole_file_rejected", "import_s") if k in out}
    print(f"[scale] {tag}: {json.dumps(brief, default=str, ensure_ascii=False)[:900]}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
