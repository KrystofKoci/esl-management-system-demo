"""PERF-3 G3 přepočet: kanonický resolver vs nezávislý SQL oracle (všechna přiřazená (produkt, prodejna) t0)."""
from datetime import datetime, timezone
from perf.run import open_db, q1, rows
from app.models.product import Product
from app.services.pricing_service import resolve_effective_pricing
db, _ = open_db()
now = datetime.now(timezone.utc)
t0 = q1(db, "SELECT id FROM tenants WHERE slug='bench-t0'")
pairs = rows(db, """SELECT DISTINCT d.assigned_product_id, d.store_id FROM esl_devices d WHERE d.tenant_id=:t
                    AND d.assigned_product_id IS NOT NULL AND d.store_id IS NOT NULL""", t=t0)
oracle = {(r[0], r[1]): r[2] for r in rows(db, """
  SELECT x.pid, x.sid,
    CASE WHEN EXISTS (SELECT 1 FROM promotion_campaigns c JOIN promotion_campaign_items ci ON ci.campaign_id=c.id
                      JOIN promotion_campaign_stores cs ON cs.campaign_id=c.id
                      WHERE c.tenant_id=:t AND c.status='SCHEDULED' AND c.starts_at<=:n AND c.ends_at>:n
                        AND cs.store_id=x.sid AND ci.product_id=x.pid AND ci.promo_price>0 AND ci.promo_price<p.base_price) THEN 'CAMPAIGN'
         WHEN EXISTS (SELECT 1 FROM promotions pr WHERE pr.product_id=x.pid AND pr.tenant_id=:t AND pr.is_active
                        AND pr.starts_at<=:n AND pr.ends_at>:n AND pr.promo_price>0 AND pr.promo_price<p.base_price) THEN 'ERP_PROMOTION'
         ELSE 'BASE' END
  FROM (SELECT DISTINCT assigned_product_id pid, store_id sid FROM esl_devices WHERE tenant_id=:t
        AND assigned_product_id IS NOT NULL AND store_id IS NOT NULL) x JOIN products p ON p.id=x.pid""", t=t0, n=now)}
mism, counts = [], {}
for pid, sid in pairs:
    got = resolve_effective_pricing(db, t0, sid, db.get(Product, pid), now=now).source
    exp = oracle[(pid, sid)]
    counts[exp] = counts.get(exp, 0) + 1
    if got != exp:
        mism.append((str(pid)[:8], str(sid)[:8], exp, got))
print(f"G3 oracle recheck: pairs={len(pairs)} expected={counts} violations={len(mism)} samples={mism[:10]}")
c3 = q1(db, "SELECT count(*) FROM promotion_campaigns WHERE tenant_id=:t AND status='SCHEDULED' AND starts_at<=:n AND ends_at>:n", t=t0, n=now)
both = q1(db, """SELECT count(DISTINCT ci.product_id) FROM promotion_campaigns c JOIN promotion_campaign_items ci ON ci.campaign_id=c.id
                 JOIN promotions pr ON pr.product_id=ci.product_id AND pr.is_active AND pr.starts_at<=:n AND pr.ends_at>:n
                 WHERE c.tenant_id=:t AND c.status='SCHEDULED' AND c.starts_at<=:n AND c.ends_at>:n""", t=t0, n=now)
print(f"active campaigns in t0={c3}; products with BOTH active campaign item and active ERP promo={both}")
db.close()
