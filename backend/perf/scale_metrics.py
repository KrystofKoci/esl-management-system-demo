"""8A-SCALE-1F: měření pro kritéria `perf/gates/scale-1f.json` (definice jsou v gate souboru a v ADR 8A-SCALE-1F).

Jen čte (PostgreSQL, soubory výsledků). Volá ho vzorkovač a vyhodnocení scénáře (perf.scale_run) a souhrn
(perf.scale_report). Žádná funkce nic nezapisuje do aplikačních tabulek.
"""
import bisect
import json
import os
import re
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

_WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"
_GROUP = "COALESCE({a}provider_connection_id, {a}tenant_id)"
_FAIR = "COALESCE({a}store_id, {a}tenant_id)"

# Prodejny se ZPŮSOBILOU prací (definice hladovění, sekce 3.3 ticketu): QUEUED, splatná, nikdo ji nedrží, není
# zaparkovaná (ta nemá termín), brána není OFFLINE, žádný circuit trasy není otevřený, prodejna je LIVE. Skip-scan
# přes ix_hardware_operations_fair: kroků je tolik, kolik je prodejen s čekající prací — ne operací ve frontě.
ELIGIBLE_STORES = text(f"""
WITH RECURSIVE s AS (
    (SELECT {_GROUP.format(a='')} AS grp, {_FAIR.format(a='')} AS store FROM hardware_operations
     WHERE next_attempt_at IS NOT NULL AND status IN {_WAITING}
     ORDER BY {_GROUP.format(a='')}, {_FAIR.format(a='')} LIMIT 1)
    UNION ALL
    SELECT x.grp, x.store FROM s CROSS JOIN LATERAL (
        SELECT {_GROUP.format(a='o.')} AS grp, {_FAIR.format(a='o.')} AS store FROM hardware_operations o
        WHERE o.next_attempt_at IS NOT NULL AND o.status IN {_WAITING}
          AND ({_GROUP.format(a='o.')}, {_FAIR.format(a='o.')}) > (s.grp, s.store)
        ORDER BY {_GROUP.format(a='o.')}, {_FAIR.format(a='o.')} LIMIT 1) x
)
SELECT s.store FROM s JOIN stores st ON st.id = s.store AND st.dispatch_mode = 'LIVE'
WHERE EXISTS (
    SELECT 1 FROM hardware_operations o
    WHERE {_GROUP.format(a='o.')} = s.grp AND {_FAIR.format(a='o.')} = s.store AND o.next_attempt_at IS NOT NULL
      AND o.status = 'QUEUED' AND o.next_attempt_at <= now() AND o.lease_expires_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM gateways g WHERE g.id = o.gateway_id AND g.health_status = 'OFFLINE')
      AND NOT EXISTS (SELECT 1 FROM hardware_circuits c WHERE c.state <> 'CLOSED'
                      AND c.provider_connection_id = o.provider_connection_id
                      AND (c.scope_type = 'PROVIDER_CONNECTION' OR (c.scope_type = 'STORE' AND c.store_id = o.store_id)
                           OR (c.scope_type = 'GATEWAY' AND c.gateway_id = o.gateway_id))))
""")


def eligible_stores(db) -> set:
    rows = db.execute(ELIGIBLE_STORES).all()
    return {str(row[0]) for row in rows}


def starvation(db, since: datetime, until: datetime, eligible_samples: list, *, window_s: float = 60.0) -> dict:
    """
    HLADOVĚNÍ podle sekce 3.3: prodejna se způsobilými operacemi nedostane ŽÁDNOU operaci déle než `window_s`, zatímco
    v témže okně dostala operaci jiná prodejna stejného připojení. „Dostat operaci“ = začátek fyzického kroku
    (řádek pokusu operace prodejny). Způsobilost se bere ze vzorků (po několika sekundách); okno se počítá jen
    z úseků, kdy byla prodejna způsobilá ve VŠECH po sobě jdoucích vzorcích. Vrací počet oken a nejdelší.
    """
    received: dict = {}
    for store_id, at in db.execute(text(
            "SELECT o.store_id, a.started_at FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id "
            "WHERE a.started_at >= :s AND a.started_at <= :u ORDER BY a.started_at"), {"s": since, "u": until}):
        received.setdefault(str(store_id), []).append(at)
    db.rollback()
    every = sorted(at for times in received.values() for at in times)
    runs: dict = {}                       # prodejna -> [(začátek, konec)] souvislé způsobilosti
    open_runs: dict = {}
    previous_at = None
    for offset, stores in eligible_samples:
        at = since + timedelta(seconds=offset)
        for store in list(open_runs):
            if store not in stores:
                runs.setdefault(store, []).append((open_runs.pop(store), previous_at))
        for store in stores:
            open_runs.setdefault(store, at)
        previous_at = at
    for store, started in open_runs.items():
        runs.setdefault(store, []).append((started, previous_at))
    windows, longest, starved_stores, examples = 0, 0.0, set(), []
    for store, spans in runs.items():
        times = received.get(store, [])
        for started, ended in spans:
            if ended is None or (ended - started).total_seconds() <= window_s:
                continue
            lo, hi = bisect.bisect_left(times, started), bisect.bisect_right(times, ended)
            points = [started, *times[lo:hi], ended]
            for a, b in zip(points, points[1:]):
                gap = (b - a).total_seconds()
                if gap <= window_s:
                    continue
                # Vlastní pokusy prodejny leží na hranicích (a, b), takže uvnitř intervalu jsou jen cizí prodejny.
                others = bisect.bisect_left(every, b) - bisect.bisect_right(every, a)
                if others > 0:
                    windows += 1
                    longest = max(longest, gap)
                    starved_stores.add(store)
                    if len(examples) < 5:
                        examples.append({"store_id": store, "from": a.isoformat(), "seconds": round(gap, 1), "others_served": others})
    return {"definition": "ticket 3.3", "window_s": window_s, "eligibility_samples": len(eligible_samples),
            "stores_ever_eligible": len(runs), "starvation_windows": windows, "starved_stores": len(starved_stores),
            "longest_starvation_s": round(longest, 1), "examples": examples}


def first_operations(db, since: datetime) -> dict:
    """Kdy vznikla první operace každé prodejny (s od začátku scénáře) a kolik prodejen práci scénáře mělo."""
    rows = db.execute(text(
        "SELECT o.store_id, extract(epoch FROM min(o.created_at) - CAST(:s AS timestamptz)) FROM hardware_operations o "
        "WHERE o.created_at >= :s GROUP BY 1"), {"s": since}).all()
    expected = db.execute(text(
        "SELECT count(DISTINCT d.store_id) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id "
        "JOIN esl_devices d ON d.id = i.esl_device_id WHERE j.requested_at >= :s"), {"s": since}).scalar()
    db.rollback()
    seconds = sorted(float(row[1]) for row in rows)
    return {"stores_with_work": int(expected or 0), "stores_with_operation": len(seconds),
            "first_store_s": round(seconds[0], 1) if seconds else None, "last_store_s": round(seconds[-1], 1) if seconds else None}


def open_attempts(db) -> dict:
    """Pokusy bez výsledku: celkem a ty starší než převzetí executoru + rezerva (porušení invariantu)."""
    from app.core.config import settings
    from app.hardware.operations import LEASE_SECONDS
    limit = LEASE_SECONDS + settings.HW_ATTEMPT_ORPHAN_GRACE_SECONDS
    row = db.execute(text(
        "SELECT count(*), count(*) FILTER (WHERE started_at < now() - make_interval(secs => :limit)), "
        "(SELECT count(*) FROM hardware_operation_attempts WHERE error_code = 'LOST_EXECUTOR') "
        "FROM hardware_operation_attempts WHERE finished_at IS NULL"), {"limit": limit}).one()
    db.rollback()
    return {"open": int(row[0]), "open_longer_than_lease_plus_grace": int(row[1]), "closed_as_lost_executor": int(row[2]),
            "limit_s": limit}


def utilization(rows: list, fields: tuple, *, limit: int, stores_total: int) -> dict:
    """
    VYUŽITÍ ROZPOČTU PŘIPOJENÍ v ustáleném stavu (sekce 2.5): vzorek každou 1 s = rozpracované operace připojení /
    rozpočet. Ustálený stav = od prvního vzorku, kdy má KAŽDÁ prodejna s prací aspoň jednu způsobilou operaci, do
    prvního vzorku, kdy zbývá méně operací než rozpočet. Zároveň obsazenost executorů ve stejných vzorcích.
    """
    col = {name: index for index, name in enumerate(fields)}
    start = next((i for i, row in enumerate(rows) if stores_total and row[col["eligible_stores"]] >= stores_total), None)
    if start is None:
        return {"steady_state": False, "reason": "žádný vzorek, kdy měly způsobilou práci všechny prodejny", "samples": 0}
    end = next((i for i in range(start + 1, len(rows)) if rows[i][col["remaining_ops"]] < limit), len(rows))
    steady = rows[start:end]
    if not steady:
        return {"steady_state": False, "reason": "prázdné okno", "samples": 0}
    used = [row[col["active_provider"]] / limit for row in steady]
    occupancy = [row[col["exec_busy"]] / row[col["exec_capacity"]] for row in steady if row[col["exec_capacity"]]]
    pick = lambda values, p: round(sorted(values)[min(len(values) - 1, int(len(values) * p))], 3)  # noqa: E731
    return {
        "steady_state": True, "from_s": steady[0][0], "to_s": steady[-1][0], "samples": len(steady), "limit": limit,
        "budget_utilization_mean": round(sum(used) / len(used), 3), "budget_utilization_p10": pick(used, 0.10),
        "budget_utilization_min": round(min(used), 3), "samples_below_80pct": sum(1 for value in used if value < 0.8),
        "executor_occupancy_mean": round(sum(occupancy) / len(occupancy), 3) if occupancy else None,
        "executor_occupancy_max": round(max(occupancy), 3) if occupancy else None,
        "executor_capacity": max((row[col["exec_capacity"]] for row in steady), default=0),
        "idle_in_tx_samples": sum(1 for row in steady if row[col["idle_in_tx"]]),
        "max_db_connections": max(row[col["db_connections"]] for row in steady),
    }


# --- soubory výsledků (logy workerů a PostgreSQL) ----------------------------------------------------------

def _window(flow: dict | None):
    return (flow["since"][:26], flow["until"][:26]) if flow else None


def _in(stamp: str, window) -> bool:
    return bool(window) and window[0][:19] <= stamp[:19] <= window[1][:19]


def dispatch_queue(directory: str, flows: dict) -> dict:
    """ČEKÁNÍ ÚLOH DISPATCHERU VE FRONTĚ (od zveřejnění do startu) a VYPRŠENÁ PŘEVZETÍ po scénářích — z logu workeru
    fronty `dispatch` (periodic_task_finished / dispatch_task_finished nesou queue_wait_ms; tick nese `recovered`)."""
    path = os.path.join(directory, "logs", "celery_worker_dispatch.jsonl")
    waits = {name: [] for name in flows}
    expired = {name: 0 for name in flows}
    lost = {name: 0 for name in flows}
    ticks = []
    if os.path.exists(path):
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if record.get("message") not in ("periodic_task_finished", "dispatch_task_finished"):
                    continue
                stamp, result = record.get("timestamp", ""), record.get("result") if isinstance(record.get("result"), dict) else {}
                name = next((n for n, flow in flows.items() if _in(stamp, _window(flow))), None)
                if record.get("task_name", "").endswith("dispatch_hardware_operations") and record.get("duration_ms") is not None:
                    ticks.append(float(record["duration_ms"]))
                if name is None:
                    continue
                if record.get("queue_wait_ms") is not None:
                    waits[name].append(float(record["queue_wait_ms"]))
                expired[name] += int(result.get("recovered") or 0)
                lost[name] += int(result.get("lost_attempts") or 0)
    pick = lambda values, p: round(sorted(values)[min(len(values) - 1, int(len(values) * p))], 1) if values else None  # noqa: E731
    return {
        "queue_wait_ms": {name: {"tasks": len(values), "p50": pick(values, 0.5), "p95": pick(values, 0.95),
                                 "p99": pick(values, 0.99), "max": round(max(values), 1) if values else None}
                          for name, values in waits.items()},
        "lease_expirations": expired, "lost_executor_attempts": lost,
        "tick_ms": {"ticks": len(ticks), "p50": pick(ticks, 0.5), "p95": pick(ticks, 0.95), "max": round(max(ticks), 1) if ticks else None},
    }


_ACQUIRED = re.compile(r"^(\S+ \S+) \S+ \[(\d+)\] LOG:\s+process \d+ acquired (\S+) on (.*?) after ([0-9.]+) ms")
_WAITING_LINE = re.compile(r"^(\S+ \S+) \S+ \[(\d+)\] LOG:\s+process \d+ still waiting for (\S+) on (.*?) after ([0-9.]+) ms")


def lock_waits(directory: str, flows: dict, *, locking_statements: int | None = None) -> dict:
    """
    ZÁMKY z logu PostgreSQL (log_lock_waits, deadlock_timeout 100 ms): každé čekání delší než 100 ms má řádek
    „still waiting“ a po získání „acquired … after N ms“. max = nejdelší dokončené čekání (nedokončené k času konce
    logu se hlásí zvlášť). p99 se vztahuje ke VŠEM zamykacím voláním scénářů (`locking_statements` z pg_stat_statements:
    SELECT … FOR UPDATE / FOR NO KEY UPDATE a pg_advisory_xact_lock): čekání pod 100 ms se nelogují, proto
    p99 < 200 ms ⟺ podíl čekání ≥ 200 ms je pod 1 % všech zamykacích volání.
    """
    path = os.path.join(directory, "logs", "postgres-locks.log")
    waits, by_flow, pending = [], {name: [] for name in flows}, {}
    if os.path.exists(path):
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                waiting = _WAITING_LINE.match(line)
                if waiting:
                    pending[waiting.group(2)] = (waiting.group(1), waiting.group(3), waiting.group(4)[:60])
                    continue
                match = _ACQUIRED.match(line)
                if not match:
                    continue
                stamp, pid, mode, target, ms = match.group(1).replace(" ", "T"), match.group(2), match.group(3), match.group(4), float(match.group(5))
                pending.pop(pid, None)
                waits.append((ms, mode, target[:60], stamp))
                name = next((n for n, flow in flows.items() if _in(stamp, _window(flow))), None)
                if name:
                    by_flow[name].append(ms)
    durations = sorted(ms for ms, *_rest in waits)
    over_200 = sum(1 for ms in durations if ms >= 200)
    summary = {
        "logged_waits_over_100ms": len(durations), "max_ms": durations[-1] if durations else 0.0,
        "over_1s": sum(1 for ms in durations if ms > 1000), "over_200ms": over_200,
        "mean_of_logged_ms": round(sum(durations) / len(durations), 1) if durations else 0.0,
        "unfinished_at_log_end": len(pending), "locking_statements": locking_statements,
        "share_over_200ms": round(over_200 / locking_statements, 6) if locking_statements else None,
        "p99_under_200ms": (over_200 / locking_statements < 0.01) if locking_statements else None,
        "by_scenario": {name: {"waits": len(values), "max_ms": max(values) if values else 0.0,
                               "over_1s": sum(1 for ms in values if ms > 1000)} for name, values in by_flow.items()},
        "longest": [{"ms": ms, "mode": mode, "on": target, "at": stamp} for ms, mode, target, stamp in sorted(waits, reverse=True)[:8]],
    }
    return summary


# --- 8A-SCALE-2F ADR 2F/17: no_starved_store ze vzorků způsobilosti po prodejnách ----------------------------

# Vzorkovač (perf.scale_run.Sampler) každých HEAVY_EVERY s: po prodejnách počet ZPŮSOBILÝCH operací (definice jako
# ELIGIBLE_STORES: QUEUED, splatná, bez lease, brána ne OFFLINE, žádný circuit trasy jiný než CLOSED, prodejna LIVE),
# počet QUEUED celkem a nejstarší splatnost. Čas vzorku = now() databáze (stejné hodiny jako started_at pokusů).
ELIGIBILITY_BY_STORE = text("""
SELECT extract(epoch FROM now()) AS at, x.store, count(*) AS queued, count(*) FILTER (WHERE x.ok) AS eligible,
       extract(epoch FROM min(x.next_attempt_at)) AS oldest_due
FROM (
    SELECT COALESCE(o.store_id, o.tenant_id) AS store, o.next_attempt_at,
           (o.next_attempt_at <= now() AND o.lease_expires_at IS NULL AND st.dispatch_mode = 'LIVE'
            AND NOT EXISTS (SELECT 1 FROM gateways g WHERE g.id = o.gateway_id AND g.health_status = 'OFFLINE')
            AND NOT EXISTS (SELECT 1 FROM hardware_circuits c WHERE c.state <> 'CLOSED'
                            AND c.provider_connection_id = o.provider_connection_id
                            AND (c.scope_type = 'PROVIDER_CONNECTION' OR (c.scope_type = 'STORE' AND c.store_id = o.store_id)
                                 OR (c.scope_type = 'GATEWAY' AND c.gateway_id = o.gateway_id)))) AS ok
    FROM hardware_operations o LEFT JOIN stores st ON st.id = o.store_id
    WHERE o.status = 'QUEUED' AND o.next_attempt_at IS NOT NULL
) x
GROUP BY x.store
""")
ELIGIBILITY_FIELDS = ("sample", "utc", "store_id", "eligible_ops", "queued_ops", "oldest_due_utc")
STARVATION_WINDOW_S = 60.0
STARVATION_MIN_SAMPLES = 2


def eligibility_by_store(db) -> tuple[float, list]:
    """(čas vzorku epoch s, [(prodejna, způsobilých, QUEUED, nejstarší splatnost epoch s | None)])."""
    rows = db.execute(ELIGIBILITY_BY_STORE).all()
    if rows:
        return float(rows[0][0]), [(str(r[1]), int(r[3]), int(r[2]), float(r[4]) if r[4] is not None else None) for r in rows]
    return float(db.execute(text("SELECT extract(epoch FROM now())")).scalar()), []


def starvation_2f17(samples, attempts: dict, until: float, *, pauses=(), window_s: float = STARVATION_WINDOW_S,
                    min_samples: int = STARVATION_MIN_SAMPLES) -> dict:
    """
    ADR 8A-SCALE-2F/17. `samples` = [(utc, {prodejna: způsobilých operací})] v pořadí vzorků, `attempts` = {prodejna:
    seřazené utc začátků pokusů (dispatch)}, `until` = konec scénáře (utc), `pauses` = [(od, do)] utc z parametru scénáře.
    Klouzavé okno [t, t + window_s) začíná v každém vzorku t (krok = interval vzorkování, žádná pevná mřížka). Pozice je
    hladovějící, když je prodejna způsobilá ve vzorku t a v dalších po sobě jdoucích vzorcích tak, aby jich bylo
    >= min_samples (všechny uvnitř okna), a žádná její operace nedostala v [t, t + window_s) pokus. Okno musí
    celé ležet ve scénáři; pozice, jejíž okno protíná pauzu scénáře, se nepočítá (vykáže se zvlášť). Navazující
    hladovějící pozice jedné prodejny tvoří jedno okno (epizodu); kritérium = 0 oken.
    """
    stores = sorted({store for _at, eligible in samples for store, count in eligible.items() if count > 0})
    windows = positions = excluded = 0
    longest, starved, examples = 0.0, {}, []
    for store in stores:
        times = attempts.get(store, [])
        episode_start, previous = None, -2
        for index in range(len(samples) - min_samples + 1):
            start = samples[index][0]
            end = start + window_s
            if end > until:
                break
            run = samples[index:index + min_samples]
            if any(eligible.get(store, 0) <= 0 or at >= end for at, eligible in run):
                continue
            if bisect.bisect_left(times, start) < bisect.bisect_left(times, end):
                continue
            if any(start < to and end > since for since, to in pauses):
                excluded += 1
                continue
            positions += 1
            if index != previous + 1:
                windows += 1
                starved[store] = starved.get(store, 0) + 1
                episode_start = start
                if len(examples) < 5:
                    examples.append({"store_id": store, "from_utc": round(start, 3)})
            longest = max(longest, end - episode_start)
            previous = index
    return {"definition": "ADR 8A-SCALE-2F/17", "window_s": window_s, "min_consecutive_samples": min_samples,
            "samples": len(samples), "stores_ever_eligible": len(stores), "starved_windows": windows,
            "starved_positions": positions, "starved_stores": len(starved), "longest_starvation_s": round(longest, 1),
            "positions_excluded_by_pause": excluded, "pauses_utc": [list(p) for p in pauses], "examples": examples}


def _open_text(path: str):
    import gzip
    return gzip.open(path, "rt", encoding="utf-8", newline="") if path.endswith(".gz") else open(path, encoding="utf-8", newline="")


def _existing(directory: str, name: str) -> str | None:
    for candidate in (name, name + ".gz"):
        path = os.path.join(directory, candidate)
        if os.path.exists(path):
            return path
    return None


def load_eligibility(path: str) -> list:
    """`<tag>-eligibility.csv[.gz]` -> [(utc, {prodejna: způsobilých})] v pořadí vzorků (řádek `*` = značka vzorku)."""
    import csv
    samples: dict = {}
    with _open_text(path) as handle:
        for row in csv.DictReader(handle):
            entry = samples.setdefault(int(row["sample"]), (float(row["utc"]), {}))
            if row["store_id"] != "*":
                entry[1][row["store_id"]] = int(row["eligible_ops"])
    return [samples[key] for key in sorted(samples)]


def load_attempts(path: str) -> dict:
    """`<tag>-attempts.csv[.gz]` -> {prodejna: seřazené utc začátků pokusů}."""
    import csv
    out: dict = {}
    with _open_text(path) as handle:
        for row in csv.DictReader(handle):
            out.setdefault(row["store_id"], []).append(float(row["started_utc"]))
    for times in out.values():
        times.sort()
    return out


def scenario_pauses(directory: str, pause_file: str | None) -> list | None:
    """Pauza měření hladovění z parametru scénáře (ADR 2F/17). S4: `s4_redis.txt` ze scale.sh — od řádku `down HH:MM:SS`
    (zapsán těsně před `docker stop`; dispatch v binding2 skončil 17:30:44, `redis_stopped_at` až 17:30:47) do
    `redis_started_at` (dispatch znovu za 4 s). Bez parametru []; deklarovaný, ale chybějící či neúplný soubor -> None."""
    if not pause_file:
        return []
    path = os.path.join(directory, pause_file)
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as handle:
        content = handle.read()
    stopped = re.search(r"^redis_stopped_at (\S+)", content, re.M)
    started = re.search(r"^redis_started_at (\S+)", content, re.M)
    down = re.search(r"^down (\d\d:\d\d:\d\d)", content, re.M)
    if not stopped or not started:
        return None
    utc = lambda value: datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp()  # noqa: E731
    begin = utc(stopped.group(1))
    if down:
        begin = min(begin, utc(stopped.group(1)[:11] + down.group(1)))
    return [(begin, utc(started.group(1)))]


def starvation_2f17_from_files(directory: str, tag: str, since: str, until: str, pause_file: str | None = None) -> dict:
    """Kritérium no_starved_store (ADR 2F/17) jen z uložených souborů scénáře; bez nich {"missing": [...]}."""
    eligibility = _existing(directory, f"{tag}-eligibility.csv")
    attempts = _existing(directory, f"{tag}-attempts.csv")
    missing = [name for name, path in ((f"{tag}-eligibility.csv", eligibility), (f"{tag}-attempts.csv.gz", attempts)) if not path]
    pauses = scenario_pauses(directory, pause_file)
    if pauses is None:
        missing.append(f"pauza scénáře {pause_file}")
    if missing:
        return {"definition": "ADR 8A-SCALE-2F/17", "missing": missing}
    begin, end = datetime.fromisoformat(since).timestamp(), datetime.fromisoformat(until).timestamp()
    samples = [sample for sample in load_eligibility(eligibility) if sample[0] >= begin]   # vzorkovač startuje před since
    result = starvation_2f17(samples, load_attempts(attempts), end, pauses=pauses)
    result["pause_file"] = pause_file
    return result


# --- ADR 8A-SCALE-2F/18: práh hladovění v SEKUNDÁCH souvislé způsobilosti, ne počtem vzorků -------------------------
STARVATION_MIN_ELIGIBLE_S = 15.0   # souvislá způsobilost od začátku okna, aby pozice mohla být hladovějící
STARVATION_MAX_GAP_S = 15.0        # mezera mezi vzorky nad tuto mez přerušuje souvislost (nelze ji doložit)


def sampling_step(samples) -> dict | None:
    """Krok vzorkování (rozdíl času po sobě jdoucích vzorků) — medián, p95, max a počet mezer nad STARVATION_MAX_GAP_S."""
    steps = sorted(b[0] - a[0] for a, b in zip(samples, samples[1:]))
    if not steps:
        return None
    return {"samples": len(samples), "median_s": round(steps[len(steps) // 2], 2), "p95_s": round(steps[int(0.95 * (len(steps) - 1))], 2),
            "max_s": round(steps[-1], 2), "gaps_over_max": sum(1 for step in steps if step > STARVATION_MAX_GAP_S)}


def starvation_2f18(samples, attempts: dict, until: float, *, pauses=(), window_s: float = STARVATION_WINDOW_S,
                    min_eligible_s: float = STARVATION_MIN_ELIGIBLE_S, max_gap_s: float = STARVATION_MAX_GAP_S) -> dict:
    """
    ADR 8A-SCALE-2F/18. Jako 2F/17 (klouzavé okno [t, t + window_s) v každém vzorku t, žádný pokus prodejny v okně,
    navazující pozice = 1 okno, pauza scénáře vylučuje), ale způsobilost se měří v SEKUNDÁCH: prodejna je způsobilá ve
    vzorku t a ve všech dalších vzorcích až do času >= t + min_eligible_s (uvnitř okna), mezi nimi žádná mezera vzorků
    > max_gap_s. Výsledek nezávisí na kroku vzorkovače (2F/17: „2 po sobě jdoucí vzorky“ = 5–28 s podle kroku).
    """
    stores = sorted({store for _at, eligible in samples for store, count in eligible.items() if count > 0})
    windows = positions = excluded = 0
    longest, starved, examples = 0.0, {}, []
    for store in stores:
        times = attempts.get(store, [])
        episode_start, previous = None, -2
        for index, (start, eligible) in enumerate(samples):
            end = start + window_s
            if end > until:
                break
            if eligible.get(store, 0) <= 0:
                continue
            reached, j = False, index
            while j + 1 < len(samples) and samples[j + 1][0] < end:
                nxt_at, nxt = samples[j + 1]
                if nxt.get(store, 0) <= 0 or nxt_at - samples[j][0] > max_gap_s:
                    break
                j += 1
                if nxt_at - start >= min_eligible_s:
                    reached = True
                    break
            if not reached:
                continue
            if bisect.bisect_left(times, start) < bisect.bisect_left(times, end):
                continue
            if any(start < to and end > since for since, to in pauses):
                excluded += 1
                continue
            positions += 1
            if index != previous + 1:
                windows += 1
                starved[store] = starved.get(store, 0) + 1
                episode_start = start
                if len(examples) < 5:
                    examples.append({"store_id": store, "from_utc": round(start, 3)})
            longest = max(longest, end - episode_start)
            previous = index
    return {"definition": "ADR 8A-SCALE-2F/18", "window_s": window_s, "min_eligible_s": min_eligible_s, "max_gap_s": max_gap_s,
            "samples": len(samples), "sampling_step": sampling_step(samples), "stores_ever_eligible": len(stores),
            "starved_windows": windows, "starved_positions": positions, "starved_stores": len(starved),
            "longest_starvation_s": round(longest, 1), "positions_excluded_by_pause": excluded,
            "pauses_utc": [list(p) for p in pauses], "examples": examples}


def starvation_definition(gate: str | None) -> str:
    """Definice no_starved_store podle kritéria v perf/gates/<gate>.json (`source`); bez kritéria 2F/17."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gates", f"{gate}.json") if gate else None
    if not path or not os.path.exists(path):
        return "2F/17"
    with open(path, encoding="utf-8") as handle:
        item = next((c for c in json.load(handle).get("hard", []) if c.get("id") == "no_starved_store"), {})
    return "2F/18" if "2F/18" in str(item.get("source", "")) else "2F/17"


def starvation_from_files(directory: str, tag: str, since: str, until: str, pause_file: str | None = None,
                          definition: str = "2F/17") -> dict:
    """no_starved_store z uložených souborů podle zvolené definice (2F/17 = starvation_2f17_from_files, 2F/18)."""
    if definition != "2F/18":
        result = starvation_2f17_from_files(directory, tag, since, until, pause_file)
        if "missing" not in result:
            eligibility = _existing(directory, f"{tag}-eligibility.csv")
            begin = datetime.fromisoformat(since).timestamp()
            result["sampling_step"] = sampling_step([s for s in load_eligibility(eligibility) if s[0] >= begin])
        return result
    eligibility = _existing(directory, f"{tag}-eligibility.csv")
    attempts = _existing(directory, f"{tag}-attempts.csv")
    missing = [name for name, path in ((f"{tag}-eligibility.csv", eligibility), (f"{tag}-attempts.csv.gz", attempts)) if not path]
    pauses = scenario_pauses(directory, pause_file)
    if pauses is None:
        missing.append(f"pauza scénáře {pause_file}")
    if missing:
        return {"definition": "ADR 8A-SCALE-2F/18", "missing": missing}
    begin, end = datetime.fromisoformat(since).timestamp(), datetime.fromisoformat(until).timestamp()
    samples = [sample for sample in load_eligibility(eligibility) if sample[0] >= begin]
    result = starvation_2f18(samples, load_attempts(attempts), end, pauses=pauses)
    result["pause_file"] = pause_file
    return result
