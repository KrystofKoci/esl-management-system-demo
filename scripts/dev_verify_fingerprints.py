"""8A-2B-10 §5: ověření kompatibility otisku nad DEV daty. JEN ČTE (žádný zápis, žádná operace, žádný hardware).

    docker compose exec -T backend python - < scripts/dev_verify_fingerprints.py

Pro každé zařízení ve stavu IN_SYNC znovu spočítá desired obsah NOVOU pipeline (rozhodnutí o renderu ->
RenderInput -> kanonický render -> otisk pixelů) a porovná ho s uloženým `desired_fingerprint`. Shoda u všech
zařízení = nasazení render pipeline žádné potvrzené zařízení „nerozsynchronizuje“ a nic se samo neodešle.
Neshoda u zařízení IN_SYNC znamená, že se od posledního potvrzení změnil obchodní vstup (cena, šablona) — vypíše
se zvlášť podle toho, zda se změnil i obchodní otisk (`applied_fingerprint`).
"""
import collections
import json
from datetime import datetime, timezone

from sqlalchemy import text

from app.db.session import SessionLocal
from app.hardware.content_fingerprint import content_fingerprint
from app.models.esl import ESLDevice
from app.models.product import Product
from app.render.canonical import render_canonical
from app.render.model import RenderError, render_key
from app.services.esl_update_service import RenderDecisionFailed, resolve_render_decision
from app.services.render_profile import is_legacy, render_profile_of
from app.services.render_service import build_render_input

db = SessionLocal()
now = datetime.now(timezone.utc)
report = collections.Counter()
by_tenant = collections.defaultdict(collections.Counter)
fingerprints, pricing_cache, template_cache, products = {}, {}, {}, {}
slugs = dict(db.execute(text("SELECT id, slug FROM tenants")).all())
devices = db.query(ESLDevice).filter(ESLDevice.display_sync_state == "IN_SYNC").order_by(ESLDevice.tenant_id, ESLDevice.id).all()
for device in devices:
    slug = slugs[device.tenant_id]
    report["in_sync_devices"] += 1
    report["legacy_profile" if is_legacy(device) else "model_profile"] += 1
    product = products.get(device.assigned_product_id)
    if product is None and device.assigned_product_id is not None:
        product = products[device.assigned_product_id] = db.get(Product, device.assigned_product_id)
    if product is None:
        by_tenant[slug]["no_product"] += 1
        continue
    try:
        pricing, template_version, background, decision = resolve_render_decision(
            db, device.tenant_id, device, product, now=now, pricing_cache=pricing_cache, template_cache=template_cache)
        render_input, _snapshot = build_render_input(template_version, product, pricing,
                                                     profile=render_profile_of(db, device), background=background)
    except (RenderDecisionFailed, RenderError) as error:
        by_tenant[slug][f"unresolvable:{getattr(error, 'stage', getattr(error, 'code', '?'))}"] += 1
        continue
    key = render_key(render_input)
    if key not in fingerprints:
        fingerprints[key] = content_fingerprint(render_canonical(render_input))
    if fingerprints[key] == device.desired_fingerprint:
        by_tenant[slug]["fingerprint_match"] += 1
    elif decision != device.applied_fingerprint:
        by_tenant[slug]["business_input_changed_since_confirmation"] += 1
    else:
        by_tenant[slug]["MISMATCH_same_business_input"] += 1
db.rollback()
db.close()
mismatches = sum(counter["MISMATCH_same_business_input"] for counter in by_tenant.values())
print("[verify] " + json.dumps({
    **report, "distinct_render_keys": len(fingerprints), "by_tenant": {slug: dict(c) for slug, c in by_tenant.items()},
    "mismatch_with_same_business_input": mismatches, "ok": mismatches == 0,
}, ensure_ascii=False, indent=1))
