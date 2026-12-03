"""8A-2B-11B §5: snímek otisků obsahu „co by kód vykreslil teď“ pro každou cenovku. JEN ČTE (žádný zápis, žádná
operace, žádný hardware).

Slouží k porovnání DVOU verzí kódu nad stejnými daty — kolika zařízením v každém tenantu se nasazením změní obraz:

    docker compose exec -T backend python - < scripts/dev_fingerprint_snapshot.py > before.json    # kód před změnou
    ... (nový kód) ...                    python - < scripts/dev_fingerprint_snapshot.py > after.json
    node scripts/dev_fingerprint_diff.js before.json after.json

Pro každé zařízení s produktem spočítá rozhodnutí o renderu -> RenderInput -> kanonický render -> otisk pixelů
přesně produkčními funkcemi. Zákonné náležitosti (8A-2B-11B) se započítají tak, jak je má tenant nastavené
(vypnuto = žádné). Skript běží i na kódu před 8A-2B-11B (náležitosti tam nejsou). Výstup: jeden řádek JSON.
"""
import json
import sys
from datetime import datetime, timezone

from sqlalchemy import text

from app.db.session import SessionLocal
from app.hardware.content_fingerprint import content_fingerprint
from app.models.esl import ESLDevice
from app.models.product import Product
from app.render.canonical import render_canonical
from app.render.model import RenderError, render_key
from app.services import pricing_service
from app.services.esl_update_service import RenderDecisionFailed, resolve_render_decision
from app.services.render_profile import render_profile_of
from app.services.render_service import build_render_input

COMPLIANCE = hasattr(pricing_service, "resolve_label_compliance")
db = SessionLocal()
now = datetime.now(timezone.utc)
slugs = dict(db.execute(text("SELECT id, slug FROM tenants")).all())
fingerprints, pricing_cache, template_cache, products, compliance_cache = {}, {}, {}, {}, {}
out: dict = {slug: {} for slug in slugs.values()}
devices = (db.query(ESLDevice).filter(ESLDevice.assigned_product_id.isnot(None))
           .order_by(ESLDevice.tenant_id, ESLDevice.id).all())
for device in devices:
    slug = slugs[device.tenant_id]
    product = products.get(device.assigned_product_id)
    if product is None:
        product = products[device.assigned_product_id] = db.get(Product, device.assigned_product_id)
    if product is None:
        continue
    try:
        pricing, template_version, background, _decision = resolve_render_decision(
            db, device.tenant_id, device, product, now=now, pricing_cache=pricing_cache, template_cache=template_cache)
        extra = {}
        if COMPLIANCE:
            key = (device.tenant_id, device.store_id, product.id)
            if key not in compliance_cache:
                compliance_cache[key] = pricing_service.resolve_label_compliance(
                    db, device.tenant_id, device.store_id, product, pricing, now=now)
            rules = pricing_service.compliance_rules(db, device.tenant_id)
            extra = {"compliance": compliance_cache[key], "tz": rules.tz}
            if hasattr(rules, "min_font_px"):          # 8A-2B-11BP: kontrola čitelnosti podle konfigurace tenantu
                extra["rules"] = rules
        render_input, _snapshot = build_render_input(
            template_version, product, pricing, profile=render_profile_of(db, device), background=background, **extra)
    except (RenderDecisionFailed, RenderError) as error:
        out[slug][str(device.id)] = ["unresolvable:" + str(getattr(error, "stage", getattr(error, "code", "?"))), []]
        continue
    key = render_key(render_input)
    if key not in fingerprints:
        fingerprints[key] = content_fingerprint(render_canonical(render_input))
    out[slug][str(device.id)] = [fingerprints[key], [element.text for element in render_input.elements if element.text]]
db.rollback()
db.close()
sys.stdout.write(json.dumps({"compliance_aware": COMPLIANCE, "at": now.isoformat(), "tenants": out}, ensure_ascii=False) + "\n")
