"""PERF-3-FINAL post-run (READ-ONLY, esl-bench only): delivery backoff behaviour across the whole window.

Pro zařízení, která NEMOHOU aktualizaci přijmout (simulátor offline nebo always_fail — žádný legitimní reset):
rekonstruuje backoff z vyčerpaných FAILED položek (po sobě jdoucí selhání n -> okno delivery_backoff_minutes(n))
a počítá AUTOMATICKÉ joby (CAMPAIGN_LIFECYCLE / PROMOTION_LIFECYCLE / AUTO_RECONCILIATION) vzniklé uvnitř
aktivního okna = porušení gate. Odděleně: zařízení "přijato, ale nepotvrzeno" (apply_probability < 1)."""
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta

from perf.run import open_db, rows
from perf.perf3 import sim_state
from app.services.esl_update_service import delivery_backoff_minutes

db, _ = open_db()
since = datetime.fromisoformat(os.environ["SINCE"])
until = datetime.fromisoformat(os.environ["UNTIL"])
AUTO = ("CAMPAIGN_LIFECYCLE", "PROMOTION_LIFECYCLE", "AUTO_RECONCILIATION")
devs = rows(db, "SELECT id, hardware_id, delivery_failures, delivery_retry_after, delivery_backoff_reason FROM esl_devices")
sims = sim_state([d[1] for d in devs])
undeliverable = {d[0]: d for d in devs if sims.get(d[1]) and (not sims[d[1]]["online"] or sims[d[1]]["always_fail"])}
unconfirmed = {d[0]: d for d in devs if sims.get(d[1]) and sims[d[1]]["online"] and not sims[d[1]]["always_fail"]
               and float(sims[d[1]]["apply_probability"]) < 1.0}
items = rows(db, """SELECT i.esl_device_id, j.reason, i.status, i.attempts, i.created_at, i.updated_at
                    FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
                    WHERE i.created_at BETWEEN :a AND :b ORDER BY i.esl_device_id, i.created_at""", a=since, b=until)
by_dev = defaultdict(list)
for it in items:
    by_dev[it[0]].append(it)

violations, per_reason = [], defaultdict(lambda: {"devices": 0, "auto_jobs": 0, "all_jobs": 0, "attempts": 0,
                                                    "exhausted_failures": 0})
auto_jobs_per_device = []
for dev_id, d in undeliverable.items():
    reason = "DEVICE_OFFLINE" if not sims[d[1]]["online"] else "UPDATE_REJECTED"
    pr = per_reason[reason]
    pr["devices"] += 1
    n = 0
    window_end = None
    auto = 0
    for _did, job_reason, status, attempts, created, updated in by_dev.get(dev_id, []):
        pr["all_jobs"] += 1
        pr["attempts"] += attempts or 0
        if job_reason in AUTO:
            auto += 1
            pr["auto_jobs"] += 1
            if window_end is not None and created < window_end:
                violations.append({"hardware_id": d[1], "reason": job_reason, "created": created.isoformat(),
                                   "backoff_until": window_end.isoformat()})
        if str(status) in ("FAILED", "JobStatus.FAILED") and (attempts or 0) >= 3:
            n += 1
            pr["exhausted_failures"] += 1
            window_end = updated + timedelta(minutes=delivery_backoff_minutes(n))
    auto_jobs_per_device.append(auto)

final_state = defaultdict(int)
for d in undeliverable.values():
    final_state[(d[2], d[4])] += 1
unconf_auto = [sum(1 for it in by_dev.get(i, []) if it[1] == "AUTO_RECONCILIATION") for i in unconfirmed]
out = {
    "window": [since.isoformat(), until.isoformat()],
    "undeliverable_devices": len(undeliverable),
    "per_reason": dict(per_reason),
    "auto_jobs_per_undeliverable_device": {"max": max(auto_jobs_per_device, default=0),
                                           "avg": round(sum(auto_jobs_per_device) / max(1, len(auto_jobs_per_device)), 2)},
    "gate_violations_auto_job_inside_active_backoff": len(violations),
    "violation_samples": violations[:10],
    "final_backoff_state_(failures,reason)->devices": {f"{k[0]}|{k[1]}": v for k, v in sorted(final_state.items(), key=str)},
    "known_limitation_unconfirmed_devices": {"devices": len(unconfirmed),
                                             "auto_reconciliation_items_total": sum(unconf_auto),
                                             "max_per_device": max(unconf_auto, default=0)},
}
print("[post-g4] " + json.dumps(out, default=str))
db.close()
