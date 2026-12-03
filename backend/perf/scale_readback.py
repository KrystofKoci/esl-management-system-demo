"""8A-SCALE-1 (upřesnění): opakované odeslání po NESOUHLASU ZPĚTNÉHO ČTENÍ odděleně od duplicitních odeslání.

    python -m perf.scale_readback watch   --size N     # pozorovatel: běží po celou dobu scénářů (do smazání .running)
    python -m perf.scale_readback summary --size N     # po scénářích: počty a zařazení případů -> readback.json

Aplikace po přijatém odeslání hned čte stav zpět; liší-li se přečtený obraz od odeslaného, operace přejde do
RETRY_WAIT (READBACK_MISMATCH) a dispatcher ji pošle ZNOVU (záměr: SET_DISPLAY je idempotentní stavem). Kód chyby se
po úspěchu z řádku operace maže, takže zpětně jde případ poznat jen ze stopy pokusů. Proto pozorovatel: jakmile
operaci v tomto stavu uvidí, přečte (jen GET, nic nezapisuje) stav zařízení v simulátoru a případ zařadí:

  SIMULATOR_FAULT   záměrná chyba simulátoru: příznak `readback_mismatch` nebo potvrzený obraz = značka simulátoru
  READ_BEFORE_WRITE simulátor příznak chyby nemá: zpětné čtení proběhlo dřív, než byl zápis odeslaného obrazu
                    v simulátoru dokončen (nebo než ho souběžný zápis stavu zařízení přepsal)
"""
import argparse
import hashlib
import json
import os
import sys
import time

from sqlalchemy import text

from perf import scale_guard

MISMATCH_MARKER = "U0lNVUxBVEVELVJFQURCQUNLLU1JU01BVENI"   # base64("SIMULATED-READBACK-MISMATCH"), simulator._MISMATCH_IMAGE
# 8A-SCALE-1G: simulátor drží místo obrazu checksum — marker nesouhlasu je checksum téhož obsahu.
MISMATCH_CHECKSUM = hashlib.sha256(b"SIMULATED-READBACK-MISMATCH").hexdigest()

# Stopa opakování po nesouhlasu: přijaté odeslání + dotaz TÉHOŽ převzetí (lease) a pak další odeslání téže generace.
RESENDS = """
SELECT s1.operation_id, s1.finished_at AS first_accepted_at, min(s2.started_at) AS resent_at, count(DISTINCT s2.id) AS resends,
       o.device_id, o.store_id
FROM hardware_operation_attempts s1
JOIN hardware_operation_attempts q ON q.operation_id = s1.operation_id AND q.lease_token = s1.lease_token AND q.attempt_kind = 'QUERY'
     AND q.finished_at IS NOT NULL
JOIN hardware_operation_attempts s2 ON s2.operation_id = s1.operation_id AND s2.generation = s1.generation AND s2.attempt_kind = 'SUBMIT'
     AND s2.attempt_number > s1.attempt_number
JOIN hardware_operations o ON o.id = s1.operation_id
WHERE s1.attempt_kind = 'SUBMIT' AND s1.outcome_class IN ('ACCEPTED', 'CONFIRMED')
GROUP BY 1, 2, 5, 6 ORDER BY 2
"""
# Všechny operace s více než jedním PŘIJATÝM odesláním téže generace (invariant ze smoke).
MULTI_ACCEPTED = """
SELECT operation_id, min(started_at) FROM hardware_operation_attempts
WHERE attempt_kind = 'SUBMIT' AND outcome_class IN ('ACCEPTED', 'CONFIRMED') GROUP BY operation_id, generation HAVING count(*) > 1
"""


def digest(value):
    return hashlib.sha256(value.encode("ascii", "replace")).hexdigest()[:16] if value else None


def _confirmed_is_marker(blob) -> bool:
    return blob.get("confirmed_checksum") == MISMATCH_CHECKSUM or blob.get("confirmed_image_base64") == MISMATCH_MARKER


def classify(blob) -> str:
    if blob is None:
        return "UNKNOWN_NO_SIMULATOR_STATE"
    if blob.get("readback_mismatch") or _confirmed_is_marker(blob):
        return "SIMULATOR_FAULT"
    return "READ_BEFORE_WRITE"


def watch(db, directory: str) -> int:
    """Každé 2 s: operace čekající na opakování po nesouhlasu -> snímek stavu zařízení v simulátoru (jen čtení)."""
    from app.adapters.esl import simulator
    seen, path = set(), os.path.join(directory, "readback-mismatch.jsonl")
    with open(path, "a", encoding="utf-8") as handle:
        while os.path.exists(os.path.join(directory, ".running")):
            # 8A-SCALE-1F: každý nesouhlas je od 1F zapsaný v řádku pokusu QUERY (error_code READBACK_MISMATCH) — i ten
            # první, po kterém se jen čte znovu. Pozorovatel proto hledá čerstvé takové pokusy (ne stav operace).
            rows = db.execute(text("""
                SELECT a.id, o.device_id, d.hardware_id, o.provider_connection_id, a.finished_at, o.next_attempt_at, o.attempt_count,
                       o.desired_fingerprint, d.confirmed_fingerprint, d.last_seen, now(), o.id
                FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id
                JOIN esl_devices d ON d.id = o.device_id
                WHERE a.error_code = 'READBACK_MISMATCH' AND a.finished_at > now() - interval '30 seconds'""")).all()
            db.rollback()
            for row in rows:
                if row[0] in seen:
                    continue
                seen.add(row[0])
                row = (row[11], *row[1:])
                try:
                    raw = simulator._redis_client.get(simulator.device_state_key(row[3], row[2]))
                    blob = json.loads(raw) if raw else None
                except Exception:  # noqa: BLE001 — výpadek Redisu (S4) nesmí pozorovatele shodit
                    blob = None
                record = {
                    "operation_id": str(row[0]), "device_id": str(row[1]), "hardware_id": row[2], "mismatch_at": row[4].isoformat(),
                    "captured_at": row[10].isoformat(), "captured_after_s": round((row[10] - row[4]).total_seconds(), 2),
                    "retry_at": row[5].isoformat() if row[5] else None, "attempt_count": row[6],
                    "db_confirmed_equals_desired": row[7] == row[8], "db_last_seen": row[9].isoformat() if row[9] else None,
                    "class": classify(blob),
                    "simulator": None if blob is None else {
                        "readback_mismatch_flag": bool(blob.get("readback_mismatch")), "always_fail": bool(blob.get("always_fail")),
                        "update_in_flight": bool(blob.get("update_in_flight")), "confirm_delay_seconds": blob.get("confirm_delay_seconds"),
                        "apply_probability": blob.get("apply_probability"),
                        "confirmed_is_mismatch_marker": _confirmed_is_marker(blob),
                        "confirmed_equals_last_sent": blob.get("confirmed_checksum") == blob.get("pending_checksum"),
                        "pending_image_sha": (blob.get("pending_checksum") or "")[:16] or None,
                        "confirmed_image_sha": (blob.get("confirmed_checksum") or "")[:16] or None,
                        "pending_price": blob.get("pending_price"), "confirmed_price": blob.get("confirmed_price"),
                        "last_seen": blob.get("last_seen"), "confirmed_at": blob.get("confirmed_at"),
                    },
                }
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
                handle.flush()
            time.sleep(5)
    return 0


def summary(db, directory: str, size: int) -> int:
    windows = {}
    for name in ("s1", "s2", "s4", "s5", "s3"):
        path = os.path.join(directory, f"{name}.json")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as handle:
                data = json.load(handle)
            windows[name] = (data["since"], data["until"])
    scenario_of = lambda at: next((n for n, (a, b) in windows.items() if a <= at.isoformat() <= b), "mimo scénáře")  # noqa: E731
    observed, path = {}, os.path.join(directory, "readback-mismatch.jsonl")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as handle:
            observed = {record["operation_id"]: record for record in map(json.loads, handle)}
    resends = db.execute(text(RESENDS)).all()
    resend_ids = {str(row[0]) for row in resends}
    multi = db.execute(text(MULTI_ACCEPTED)).all()
    cases, by_class, by_scenario = [], {}, {}
    for row in resends:
        seen = observed.get(str(row[0]))
        kind = seen["class"] if seen else "NOT_OBSERVED"
        scenario = scenario_of(row[1])
        by_class[kind] = by_class.get(kind, 0) + 1
        by_scenario.setdefault(scenario, {}).setdefault(kind, 0)
        by_scenario[scenario][kind] += 1
        cases.append({"operation_id": str(row[0]), "scenario": scenario, "first_accepted_at": row[1].isoformat(),
                      "resent_at": row[2].isoformat(), "resent_after_s": round((row[2] - row[1]).total_seconds(), 1),
                      "resends": row[3], "class": kind, "observed": seen})
    other = [{"operation_id": str(row[0]), "scenario": scenario_of(row[1])} for row in multi if str(row[0]) not in resend_ids]
    recorded = db.execute(text(
        "SELECT count(*), count(DISTINCT operation_id), count(*) FILTER (WHERE safe_message LIKE '%RECHECK'), "
        "count(*) FILTER (WHERE safe_message LIKE '%RESEND'), count(*) FILTER (WHERE safe_message LIKE '%FAILED') "
        "FROM hardware_operation_attempts WHERE error_code = 'READBACK_MISMATCH'")).one()
    out = {
        "size": size, "operations_total": db.execute(text("SELECT count(*) FROM hardware_operations")).scalar(),
        # 8A-SCALE-1F: stopa nesouhlasů v pokusech (každý nesouhlas = jeden řádek pokusu QUERY s rozhodnutím).
        "mismatches_recorded_in_attempts": {"attempts": recorded[0], "operations": recorded[1], "recheck": recorded[2],
                                            "resend": recorded[3], "failed": recorded[4]},
        "observed_by_watcher": len(observed),
        "readback_mismatch_resends": len(resends), "by_class": by_class, "by_scenario": by_scenario,
        "observed_but_not_resent": sorted(set(observed) - resend_ids),
        "operations_with_multiple_accepted_submits": len(multi),
        "duplicate_submits_other_than_readback_resend": len(other), "other_duplicates": other, "cases": cases,
    }
    with open(os.path.join(directory, "readback.json"), "w", encoding="utf-8") as handle:
        json.dump(out, handle, indent=1, ensure_ascii=False, default=str)
    print("[scale] readback: " + json.dumps({k: v for k, v in out.items() if k != "cases"}, ensure_ascii=False, default=str)[:900])
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("watch", "summary"))
    parser.add_argument("--size", type=int, required=True)
    args = parser.parse_args(argv)
    scale_guard.enforce()
    from app.db.session import SessionLocal
    db = SessionLocal()
    scale_guard.enforce(db)
    directory = os.path.join(os.environ.get("BENCH_RESULTS_DIR", "/results"), str(args.size), os.environ.get("SCALE_RUN_DIR", ""))
    return watch(db, directory) if args.mode == "watch" else summary(db, directory, args.size)


if __name__ == "__main__":
    sys.exit(main())
