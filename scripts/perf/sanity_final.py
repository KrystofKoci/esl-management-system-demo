"""PERF-3-FINAL section 5 sanity (esl-bench only, guard via open_db): fixes present in final build."""
import inspect, time
from datetime import datetime, timezone
from sqlalchemy import text
from perf.run import open_db, q1, rows, measure
from app.services import promotion_sync as ps, esl_update_service as svc
from app.models.esl import ESLDevice
db, engine = open_db()
def idle():
    for _ in range(240):
        n = q1(db, "SELECT count(*) FROM esl_update_job_items WHERE status IN ('QUEUED','PROCESSING')"); db.commit()
        if not n: return
        time.sleep(0.5)
# A. FIX-01: promotion reconcile with campaign+promotion overlap does not churn
both = q1(db, """SELECT count(DISTINCT d.id) FROM esl_devices d JOIN promotion_campaign_items ci ON ci.product_id=d.assigned_product_id
                 JOIN promotion_campaigns c ON c.id=ci.campaign_id AND c.status='SCHEDULED' AND c.starts_at<=now() AND c.ends_at>now()
                 JOIN promotion_campaign_stores cs ON cs.campaign_id=c.id AND cs.store_id=d.store_id
                 WHERE EXISTS (SELECT 1 FROM promotions p WHERE p.product_id=d.assigned_product_id)""")
runs = []
for _ in range(3):
    r = svc.reconcile_promotion_prices(db); db.commit(); idle(); runs.append(r["jobs_created"])
print(f"[sanity] A FIX-01: devices with active campaign + promotion rows={both}; promotion reconcile jobs_created x3 = {runs}")
# B. E1: batched propagation present
src = inspect.getsource(ps)
print(f"[sanity] B E1: _create_propagation_jobs={'_create_propagation_jobs' in src}, savepoint={'begin_nested' in src}, "
      f"commit_before_dispatch={src.index('db.commit()', src.index('created_jobs = _create_propagation_jobs')) < src.index('dispatch_update_jobs(db, created_jobs)')}")
# C. G4: columns + gate
cols = [r[0] for r in rows(db, "SELECT column_name FROM information_schema.columns WHERE table_name='esl_devices' AND column_name LIKE 'delivery%' ORDER BY 1")]
in_backoff = q1(db, "SELECT count(*) FROM esl_devices WHERE delivery_retry_after > now()")
db.commit()
r = svc.reconcile_campaign_render_state(db); db.commit()
print(f"[sanity] C G4: columns={cols}; devices in active backoff={in_backoff}; campaign reconcile skipped_backoff={r['skipped_backoff']} jobs_created={r['jobs_created']}")
print(f"[sanity] gate in code: campaign={'skipped_backoff' in inspect.getsource(svc._reconcile_one_device_render_state)}, "
      f"promotion={'delivery_backoff_active' in inspect.getsource(svc.reconcile_promotion_prices)}, "
      f"recovery={'delivery_backoff_active' in inspect.getsource(svc.reconcile_device_after_recovery)}")
db.close()
