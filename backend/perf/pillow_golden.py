"""
Ticket Pillow 10.4.0 -> 13.0.0: golden sada renderu PŘED a PO upgradu (stejný kód, jiná verze Pillow).

    python -m perf.pillow_golden render <out_dir>          # PNG (canonical + panel) + manifest.json s otisky
    python -m perf.pillow_golden compare <before> <after> <diff_dir>   # rozdílné pixely, max. odchylka, diff obrázky

Sada: celý golden katalog (tests/render_catalog.py, všechny případy a jejich palety), produkční šablony z app.seed
(BASIC, PROMO, COMPLIANCE_BASIC, COMPLIANCE_PROMO) ve všech paletách a rotacích, běžná i akční cena, dlouhý
název s diakritikou; legacy cesta render_service.render_template; MFA QR (qrcode.make jako mfa_service).
Nic nezapisuje do DB ani mimo <out_dir> / <diff_dir>.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _cases():
    import render_catalog as catalog
    from app import seed
    from app.render.model import PALETTES, ROTATIONS, RenderProfile
    from app.services.render_service import build_render_input
    for name, palette in catalog.pairs():
        yield f"catalog__{name}__{palette}", catalog.build(name, palette)
    templates = {"basic": seed.BASIC_TEMPLATE_ELEMENTS, "promo": seed.PROMO_TEMPLATE_ELEMENTS,
                 "compliance_basic": seed.COMPLIANCE_BASIC_TEMPLATE_ELEMENTS,
                 "compliance_promo": seed.COMPLIANCE_PROMO_TEMPLATE_ELEMENTS}
    products = {"regular": (catalog._product("Mléko polotučné 1 l"), ("29.90", None)),
                "sale_long_cs": (catalog._product(catalog.LONG_NAME + " " + catalog.CZECH), ("1299.90", "999.90"))}
    for number, (tname, elements) in enumerate(templates.items()):
        template = catalog._template(100 + number, elements)
        for pname, (product, (base, effective)) in products.items():
            for palette in PALETTES:
                background = catalog.SALE_BACKGROUND[palette] if effective else "WHITE"
                pricing = catalog._pricing(base, effective, background=background, ends_at=catalog.MIDNIGHT,
                                           starts_at=catalog.NOW)
                for rotation in ROTATIONS:
                    profile = RenderProfile(width=catalog.WIDTH, height=catalog.HEIGHT, palette=palette, rotation=rotation)
                    render_input, _ = build_render_input(template, product, pricing, profile=profile, background=background)
                    yield f"seed__{tname}__{pname}__{palette}__r{rotation}", render_input


def render(out: Path) -> None:
    import PIL
    import qrcode
    import render_catalog as catalog
    from app.hardware.content_fingerprint import content_fingerprint
    from app.render.pipeline import render_artifacts
    from app.services.render_service import render_template
    out.mkdir(parents=True, exist_ok=True)
    manifest = {"pillow": PIL.__version__, "qrcode": getattr(qrcode, "__version__", None), "images": {}}
    for key, render_input in _cases():
        rendered = render_artifacts(render_input, with_panel=True)
        (out / f"{key}__canonical.png").write_bytes(rendered.canonical.data)
        (out / f"{key}__panel.png").write_bytes(rendered.panel.data)
        manifest["images"][key] = {"render_key": rendered.render_key, "content_fingerprint": rendered.content_fingerprint,
                                   "canonical_sha256": rendered.canonical.content_hash,
                                   "panel_sha256": rendered.panel.content_hash}
    case = catalog.CASES["legacy_device_without_model"]
    png, _ = render_template(case["template"], case["product"], None, catalog.WIDTH, catalog.HEIGHT,
                             pricing=catalog._pricing(*case["price"]))
    (out / "legacy__render_template__canonical.png").write_bytes(png)
    manifest["images"]["legacy__render_template"] = {"content_fingerprint": content_fingerprint(png),
                                                     "canonical_sha256": _sha(png)}
    uri = "otpauth://totp/ESL:golden%40example.test?secret=JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&issuer=ESL"
    buffer = io.BytesIO()
    qrcode.make(uri, box_size=6, border=2).save(buffer, format="PNG")
    (out / "mfa_qr__canonical.png").write_bytes(buffer.getvalue())
    manifest["images"]["mfa_qr"] = {"uri": uri, "content_fingerprint": content_fingerprint(buffer.getvalue()),
                                    "canonical_sha256": _sha(buffer.getvalue())}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"Pillow {PIL.__version__}: {len(manifest['images'])} renderů -> {out}")


def _pixels(path: Path) -> Image.Image:
    with Image.open(path) as image:
        return image.convert("RGB")


def compare(before: Path, after: Path, diff_dir: Path) -> dict:
    """Každý PNG z `before` proti stejnojmennému v `after`: rozdílné pixely (RGB po dekódování), max. odchylka kanálu,
    shoda otisku a bajtů; při rozdílu diff obrázek (před | po | rozdíl červeně)."""
    diff_dir.mkdir(parents=True, exist_ok=True)
    old, new = (json.loads((d / "manifest.json").read_text(encoding="utf-8")) for d in (before, after))
    rows = {}
    for path in sorted(before.glob("*.png")):
        a, b = _pixels(path), _pixels(after / path.name)
        if a.size != b.size:
            rows[path.name] = {"size_before": a.size, "size_after": b.size, "diff_pixels": a.width * a.height, "max_dev": 255}
            continue
        pa, pb = a.tobytes(), b.tobytes()
        changed, max_dev = 0, 0
        marks = bytearray(len(pa) // 3)
        for i in range(0, len(pa), 3):
            dev = max(abs(pa[i] - pb[i]), abs(pa[i + 1] - pb[i + 1]), abs(pa[i + 2] - pb[i + 2]))
            if dev:
                changed += 1
                marks[i // 3] = 1
                max_dev = max(max_dev, dev)
        rows[path.name] = {"pixels": a.width * a.height, "diff_pixels": changed, "max_dev": max_dev,
                           "bytes_identical": path.read_bytes() == (after / path.name).read_bytes()}
        if changed:
            diff = Image.new("RGB", a.size, (255, 255, 255))
            diff.putdata([(255, 0, 0) if m else (255, 255, 255) for m in marks])
            sheet = Image.new("RGB", (a.width * 3 + 8, a.height), (64, 64, 64))
            for index, image in enumerate((a, b, diff)):
                sheet.paste(image, (index * (a.width + 4), 0))
            sheet.save(diff_dir / path.name.replace(".png", f"__diff_{changed}px.png"), format="PNG")
    fingerprints = {key: (old["images"][key].get("content_fingerprint") == new["images"].get(key, {}).get("content_fingerprint"))
                    for key in old["images"]}
    summary = {"pillow_before": old["pillow"], "pillow_after": new["pillow"], "images": len(rows),
               "images_with_diff": sum(1 for r in rows.values() if r["diff_pixels"]),
               "png_bytes_differ": sum(1 for r in rows.values() if not r.get("bytes_identical")),
               "fingerprints_compared": len(fingerprints),
               "fingerprints_changed": sorted(k for k, same in fingerprints.items() if not same),
               "render_keys_changed": sorted(k for k, v in old["images"].items()
                                             if v.get("render_key") != new["images"].get(k, {}).get("render_key")),
               "rows": rows}
    (diff_dir / "compare.json").write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "rows"}, indent=1))
    return summary


if __name__ == "__main__":
    command, *paths = sys.argv[1:]
    if command == "render":
        render(Path(paths[0]))
    elif command == "compare":
        compare(Path(paths[0]), Path(paths[1]), Path(paths[2]))
    else:
        raise SystemExit(__doc__)
