"""8A-2B-10 §8: měření render pipeline na DEV tenantu demo-retail-* standardním tokem změny ceny.

    docker compose exec -T backend python - < scripts/dev_measure_render.py            # jen DEV
    MEASURE_PRODUCTS=20 MEASURE_TENANT=demo-retail-42 MEASURE_DELTA=1.00 ...               # volitelně

Změní cenu N produktů (POST /api/products/{id}/price — stejná cesta jako uživatel; propagace na cenovky běží
inline v tomto procesu) a vypíše: počet operací, různých render_key, provedených renderů, cache hit rate,
vytvořené artefakty podle druhu, uložené bajty proti legacy base64 (bajty na operaci před / po), čas renderu
p50 / p95 a počet SQL na zařízení. Mění JEN ceny vybraných produktů demo tenantu (nikdy demo) a to, co z
té změny standardně plyne (joby, operace, artefakty). Nic nemaže.
"""
import json
import os
import statistics
import time
from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy import text

from app.core.security import create_access_token
from app.db.session import SessionLocal, engine
from app.main import app as fastapi_app
from app.services import artifact_service
from perf.dispatcher import SqlCount

TENANT = os.environ.get("MEASURE_TENANT", "demo-retail-42")
PRODUCTS = int(os.environ.get("MEASURE_PRODUCTS", "20"))
DELTA = float(os.environ.get("MEASURE_DELTA", "1.00"))
assert TENANT.startswith("demo-retail-"), "měření běží jen na demo tenantu (nikdy demo)"
db = SessionLocal()


def rows(sql, **params):
    out = db.execute(text(sql), params).all()
    db.rollback()
    return out


tenant_id = rows("SELECT id FROM tenants WHERE slug = :s", s=TENANT)[0][0]
admin_id = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND r.name = 'TENANT_ADMIN' "
                "ORDER BY u.email LIMIT 1", t=tenant_id)[0][0]
headers = {"Authorization": f"Bearer {create_access_token(str(admin_id), str(tenant_id))}"}
api = TestClient(fastapi_app)
products = rows(
    "SELECT p.id, p.base_price, count(d.id) AS devices FROM products p JOIN esl_devices d ON d.assigned_product_id = p.id "
    "WHERE p.tenant_id = :t AND d.lifecycle_status = 'ACTIVE' GROUP BY p.id, p.base_price ORDER BY p.id LIMIT :n",
    t=tenant_id, n=PRODUCTS)
legacy = rows("SELECT count(*), coalesce(sum(octet_length(image_base64)), 0) FROM esl_renders "
              "WHERE tenant_id = :t AND image_base64 IS NOT NULL", t=tenant_id)[0]
profiles = rows("SELECT count(*) FROM (SELECT DISTINCT display_width, display_height, display_colors::text, device_model_id "
                "FROM esl_devices WHERE tenant_id = :t AND assigned_product_id = ANY(:p)) x",
                t=tenant_id, p=[row.id for row in products])[0][0]
started = datetime.now(timezone.utc)
artifact_service.forget()
artifact_service.STATS.reset()
sql_total, wall = 0, time.perf_counter()
for product in products:
    with SqlCount(engine) as sql:
        response = api.post(f"/api/products/{product.id}/price", headers=headers,
                            json={"new_price": round(float(product.base_price) + DELTA, 2), "currency": "CZK"})
    assert response.status_code == 200, (response.status_code, response.text[:300])
    sql_total += len(sql.statements)
wall = time.perf_counter() - wall
stats = artifact_service.STATS

operations = rows("SELECT status, count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at >= :s GROUP BY 1 ORDER BY 1",
                  t=tenant_id, s=started)
merged = rows("SELECT count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at < :s AND updated_at >= :s "
              "AND canonical_artifact_id IS NOT NULL", t=tenant_id, s=started)[0][0]
renders = rows("SELECT count(*), count(DISTINCT rendered_data->>'render_key'), count(image_base64) FROM esl_renders "
               "WHERE tenant_id = :t AND created_at >= :s", t=tenant_id, s=started)[0]
artifacts = rows("SELECT kind, count(*), sum(size_bytes) FROM rendered_artifacts WHERE tenant_id = :t AND created_at >= :s "
                 "GROUP BY 1 ORDER BY 1", t=tenant_id, s=started)
sync = rows("SELECT display_sync_state, count(*) FROM esl_devices WHERE tenant_id = :t AND assigned_product_id = ANY(:p) "
            "GROUP BY 1 ORDER BY 1", t=tenant_id, p=[row.id for row in products])
devices = sum(row.devices for row in products)
targets = renders[0]                                   # nové cíle operací (= nové řádky renderu = odeslání nového obsahu)
new_bytes = sum(row[2] for row in artifacts)
hits = stats.memory_hits + stats.db_hits
ms = sorted(stats.render_ms)
report = {
    "tenant": TENANT, "products_changed": len(products), "devices_of_products": devices, "distinct_profiles": profiles,
    "wall_s": round(wall, 2),
    "operations_created": {status: count for status, count in operations}, "operations_merged_to_new_target": merged,
    "new_operation_targets": targets, "distinct_render_keys": renders[1], "renders_performed": stats.renders,
    "cache": {"memory_hits": stats.memory_hits, "db_hits": stats.db_hits,
              "hit_rate": round(hits / (hits + stats.renders), 4) if hits + stats.renders else None},
    "artifacts_created": {kind: {"count": count, "bytes": size} for kind, count, size in artifacts},
    "new_rows_with_base64": renders[2],
    "bytes": {"legacy_renders_with_image": legacy[0], "legacy_base64_bytes": legacy[1],
              "legacy_bytes_per_operation": round(legacy[1] / legacy[0]) if legacy[0] else None,
              "new_artifact_bytes_total": new_bytes,
              "new_bytes_per_operation": round(new_bytes / targets, 1) if targets else None},
    "render_ms": {"count": len(ms), "p50": round(statistics.median(ms), 2) if ms else None,
                  "p95": round(ms[max(0, int(len(ms) * 0.95) - 1)], 2) if ms else None,
                  "max": round(ms[-1], 2) if ms else None},
    "sql": {"total": sql_total, "per_device": round(sql_total / devices, 2) if devices else None},
    "sync_state_of_changed_devices": {state: count for state, count in sync},
}
print("[measure] " + json.dumps(report, ensure_ascii=False, indent=1, default=str))
db.close()
