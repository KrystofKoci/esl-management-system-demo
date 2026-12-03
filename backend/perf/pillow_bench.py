"""
Ticket Pillow 10.4.0 -> 13.0.0: párový mikrobenchmark renderu golden sady (náhrada perf.sh A/B — perf.sh měří všechny
varianty v JEDNOM image ze stromu, takže změnu závislosti porovnat neumí).

    python -m perf.pillow_bench round <out.json>       # jedno kolo v aktuálním image (A = 10.4.0, B = 13.0.0)
    python -m perf.pillow_bench summary <dir> [max_pct]   # medián párových rozdílů, p95, velikosti panelů, verdikt

Kolo = stejná golden sada jako perf.pillow_golden (220 vstupů + legacy render_template + MFA QR = 442 PNG):
1 zahřívací průchod, pak REPEAT průchodů; hodnota kola = medián průchodů. Metriky (s):
  render_total     — celá sada: render_artifacts(with_panel=True) + legacy render_template + MFA QR (442 PNG),
  canonical_encode — jen encode_png nad předem vykreslenými RGB rastry (220),
  panel_encode     — jen PNG uložení předem kvantizovaných panelů (220).
Práh (stanovil vlastník pro tento ticket, gates soubor se nevytváří): medián párového rozdílu render_total <= +5 %.
"""
from __future__ import annotations

import io
import json
import statistics
import sys
import time
from pathlib import Path

REPEAT = 5


def _passes(fn, repeat=REPEAT) -> float:
    fn()                                                    # zahřátí (fonty, cache)
    times = []
    for _ in range(repeat):
        started = time.perf_counter()
        fn()
        times.append(time.perf_counter() - started)
    return statistics.median(times)


def round_(out: Path) -> None:
    import PIL
    import qrcode
    import render_catalog as catalog
    from app.render.canonical import encode_png, render_canonical_image
    from app.render.panel import _TRANSPOSE, quantize
    from app.render.pipeline import render_artifacts
    from app.services.render_service import render_template
    from perf.pillow_golden import _cases

    inputs = [render_input for _key, render_input in _cases()]
    legacy = catalog.CASES["legacy_device_without_model"]
    legacy_pricing = catalog._pricing(*legacy["price"])
    uri = "otpauth://totp/ESL:golden%40example.test?secret=JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&issuer=ESL"

    def render_all():
        for render_input in inputs:
            render_artifacts(render_input, with_panel=True)
        render_template(legacy["template"], legacy["product"], None, catalog.WIDTH, catalog.HEIGHT, pricing=legacy_pricing)
        qrcode.make(uri, box_size=6, border=2).save(io.BytesIO(), format="PNG")

    rasters = [render_canonical_image(render_input) for render_input in inputs]
    panels = []
    for render_input, raster in zip(inputs, rasters):
        panel = quantize(raster, render_input.profile.palette)
        if render_input.profile.rotation:
            panel = panel.transpose(_TRANSPOSE[render_input.profile.rotation])
        panels.append(panel)

    def save_panels():
        for panel in panels:
            panel.save(io.BytesIO(), format="PNG")

    def encode_canonical():
        for raster in rasters:
            encode_png(raster)

    sizes = {"panel_png_bytes": 0, "canonical_png_bytes": 0}
    for panel, raster in zip(panels, rasters):
        buffer = io.BytesIO()
        panel.save(buffer, format="PNG")
        sizes["panel_png_bytes"] += len(buffer.getvalue())
        sizes["canonical_png_bytes"] += len(encode_png(raster))
    result = {"pillow": PIL.__version__, "inputs": len(inputs), "panels": len(panels), "repeat": REPEAT,
              "render_total": _passes(render_all), "canonical_encode": _passes(encode_canonical),
              "panel_encode": _passes(save_panels), **sizes}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(result))


METRICS = ("render_total", "canonical_encode", "panel_encode")


def _p95(values: list[float]) -> float:
    ordered = sorted(values)
    return ordered[max(0, -(-95 * len(ordered) // 100) - 1)]      # nearest-rank


def summary(directory: Path, max_pct: float = 5.0) -> dict:
    rounds = sorted({int(p.stem.split("_")[0].removeprefix("round")) for p in directory.glob("round*_*.json")})
    data = {variant: [json.loads((directory / f"round{i:02d}_{variant}.json").read_text(encoding="utf-8")) for i in rounds]
            for variant in ("A", "B")}
    out = {"rounds": len(rounds), "order": "střídavě: sudé kolo A pak B, liché B pak A",
           "pillow": {v: sorted({r["pillow"] for r in data[v]}) for v in data}, "metrics": {}}
    for metric in METRICS:
        a = [r[metric] for r in data["A"]]
        b = [r[metric] for r in data["B"]]
        paired = [(y - x) / x * 100 for x, y in zip(a, b)]
        out["metrics"][metric] = {"A_median_s": statistics.median(a), "A_p95_s": _p95(a),
                                  "B_median_s": statistics.median(b), "B_p95_s": _p95(b),
                                  "paired_diff_median_pct": statistics.median(paired), "paired_diff_p95_pct": _p95(paired),
                                  "paired_diff_pct": [round(v, 2) for v in paired]}
    out["sizes"] = {v: {k: data[v][0][k] for k in ("panel_png_bytes", "canonical_png_bytes")} for v in data}
    verdict = out["metrics"]["render_total"]["paired_diff_median_pct"]
    out["threshold"] = {"metric": "render_total", "max_paired_diff_median_pct": max_pct,
                        "source": "rozhodnutí vlastníka v zadání ticketu Pillow 13 (stejná mez jako perf gate +5 %)"}
    out["verdict"] = "PASS" if verdict <= max_pct else "FAIL"
    (directory / "SUMMARY.json").write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(out, indent=1))
    return out


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
    command, *args = sys.argv[1:]
    if command == "round":
        round_(Path(args[0]))
    elif command == "summary":
        summary(Path(args[0]), float(args[1]) if len(args) > 1 else 5.0)
    else:
        raise SystemExit(__doc__)
