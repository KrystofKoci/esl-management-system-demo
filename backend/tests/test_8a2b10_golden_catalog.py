"""
8A-2B-10 (doplněk C) — golden katalog okrajových případů pro každou paletu (BW, BWR).
Reference: tests/golden/render_catalog/. Při neshodě hashe vznikne rozdílový obrázek v tests/_golden_diff/
(očekávaný | skutečný | rozdíl) a test na něj odkáže.
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b10_golden_catalog.py -v`
"""
import hashlib
import io
import json
import os

import pytest
from PIL import Image

import render_catalog as catalog
from app.adapters.esl.encoders import SimulatorEncoder
from app.render.fonts import DEFAULT_FONT_SHA256, font_path, missing_glyphs
from app.render.formatting import NBSP, format_price_cs
from app.render.model import PALETTE_COLORS, PALETTES, RenderError
from app.render.pipeline import render_artifacts

UPDATE = os.environ.get("UPDATE_GOLDEN") == "1"
PAIRS = catalog.pairs()
ELLIPSIS = chr(0x2026)


def _render(name, palette):
    return render_artifacts(catalog.build(name, palette), SimulatorEncoder(), with_panel=True)


def _summary(rendered) -> dict:
    return {"render_key": rendered.render_key, "canonical_sha256": rendered.canonical.content_hash,
            "panel_sha256": rendered.panel.content_hash, "content_fingerprint": rendered.content_fingerprint,
            "panel_pixels_sha256": catalog.panel_pixels_sha256(rendered.panel.data)}


# Ticket Pillow 13: panel se porovnává obsahem (mode, rozměry, paleta, pixely), ne bajty PNG — `panel_sha256` je v
# manifestu jen informativní (bajty závisí na PNG kodéru Pillow). Canonical PNG a render_key dál na bajty.
COMPARED = ("render_key", "canonical_sha256", "content_fingerprint", "panel_pixels_sha256")


def _compared(summary: dict) -> dict:
    return {key: summary.get(key) for key in COMPARED}


def _update_references() -> None:
    catalog.GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    manifest = {"_info": catalog.load_manifest().get("_info", {})}     # popis polí (panel_sha256 jen informativní)
    for name, palette in PAIRS:
        rendered = _render(name, palette)
        catalog.golden_path(name, palette).write_bytes(rendered.panel.data)
        manifest.setdefault(name, {})[palette] = _summary(rendered)
    catalog.MANIFEST.write_text(json.dumps(manifest, indent=2, sort_keys=True) + chr(10), encoding="utf-8")


if UPDATE:  # jen při vědomém přegenerování: reference se přepíšou PŘED testy tohoto souboru (žádný skip v běžném běhu)
    _update_references()


@pytest.mark.parametrize("name,palette", PAIRS)
def test_golden_hash(name, palette):
    expected = catalog.load_manifest().get(name, {}).get(palette)
    assert expected is not None, f"chybí reference pro {name}/{palette} (UPDATE_GOLDEN=1)"
    rendered = _render(name, palette)
    actual = _compared(_summary(rendered))
    if actual != _compared(expected):
        reference = catalog.golden_path(name, palette)
        diff = catalog.write_diff(name, palette, reference.read_bytes() if reference.exists() else None, rendered.panel.data)
        pytest.fail(f"golden neshoda {name}/{palette}: rozdílový obrázek {diff}; očekáváno {_compared(expected)}, je {actual}")
    assert catalog.panel_pixels_sha256(catalog.golden_path(name, palette).read_bytes()) == actual["panel_pixels_sha256"]
    assert rendered.wire.data == rendered.canonical.data and rendered.wire.encoder_key == "simulator.png"


def _reencoded_panel(png: bytes, change) -> bytes:
    with Image.open(io.BytesIO(png)) as image:
        image.load()
        changed = image.copy()
    change(changed)
    buffer = io.BytesIO()
    changed.save(buffer, format="PNG")
    return buffer.getvalue()


def test_panel_comparison_catches_one_pixel_and_one_palette_entry():
    """Porovnání panelu obsahem musí shodit golden test při změně jediného pixelu nebo jedné položky palety;
    samotné překódování PNG (jiné bajty, stejný obsah) ho shodit nesmí."""
    panel = _render("price_cs", "BWR").panel.data
    reference = catalog.panel_pixels_sha256(panel)

    def flip_pixel(image):
        image.putpixel((0, 0), 1 - image.getpixel((0, 0)) if image.getpixel((0, 0)) < 2 else 0)

    def change_palette_entry(image):
        palette = image.getpalette()
        palette[3 * 2] = 254                                # červená (255, 0, 0) -> (254, 0, 0)
        image.putpalette(palette)

    assert catalog.panel_pixels_sha256(_reencoded_panel(panel, lambda image: None)) == reference
    assert catalog.panel_pixels_sha256(_reencoded_panel(panel, flip_pixel)) != reference
    assert catalog.panel_pixels_sha256(_reencoded_panel(panel, change_palette_entry)) != reference


def test_golden_mismatch_writes_a_diff_image(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "DIFF_DIR", tmp_path)
    expected = _render("price_cs", "BW").panel.data
    actual = _render("price_four_digits", "BW").panel.data
    path = catalog.write_diff("price_cs", "BW", expected, actual)
    sheet = Image.open(path)
    assert path.parent == tmp_path and "__diff_" in path.name and not path.name.endswith("_0px.png")
    assert sheet.size == (catalog.WIDTH * 3 + 8, catalog.HEIGHT)
    reds = sum(1 for pixel in catalog.rgb_pixels(sheet.crop((2 * (catalog.WIDTH + 4), 0, sheet.width, sheet.height))) if pixel == (255, 0, 0))
    assert reds == int(path.stem.rsplit("_", 1)[1].removesuffix("px")) > 0


@pytest.mark.parametrize("name,palette", PAIRS)
def test_panel_uses_only_palette_colors_and_profile_size(name, palette):
    rendered = _render(name, palette)
    panel = Image.open(io.BytesIO(rendered.panel.data))
    allowed = {PALETTE_COLORS[color] for color in PALETTES[palette]}
    profile = catalog.profile_for(catalog.CASES[name], palette)       # 8A-2B-11BP: i model 400×300, nejen 296×128
    assert panel.mode == "P" and panel.size == (profile.width, profile.height)
    assert set(catalog.rgb_pixels(panel)) <= allowed
    if catalog.CASES[name].get("sale") and palette != "BW":
        expected = {"RED": (255, 0, 0), "YELLOW": (255, 255, 0)}[catalog.SALE_BACKGROUND[palette]]
        assert panel.convert("RGB").getpixel((0, 0)) == expected      # akční cenovka: barevné pozadí panelu
    else:
        assert panel.convert("RGB").getpixel((0, 0)) == (255, 255, 255)


def _ink_bbox(rendered, background=(255, 255, 255)):
    image = Image.open(io.BytesIO(rendered.canonical.data)).convert("RGB")
    xs = [index % image.width for index, pixel in enumerate(catalog.rgb_pixels(image)) if pixel != background]
    return min(xs), max(xs)


@pytest.mark.parametrize("name", ["long_name_ellipsis", "long_name_wrap", "czech_diacritics"])
def test_long_text_never_overflows_its_element(name):
    """Dlouhý název se zkrátí s výpustkou nebo zalomí; nic se nekreslí mimo šířku prvku (x 6..290)."""
    render_input = catalog.build(name, "BW")
    left, right = _ink_bbox(render_artifacts(render_input))
    assert 6 <= left and right <= 290, (left, right)
    assert any(len(text) > 40 for text in catalog.texts(render_input))   # vstup nese PLNÝ text, zkracuje až renderer


def test_ellipsis_and_wrap_are_different_renderings_of_the_same_name():
    assert _render("long_name_ellipsis", "BW").canonical.content_hash != _render("long_name_wrap", "BW").canonical.content_hash


def test_font_is_in_the_repo_and_covers_czech():
    with open(font_path(), "rb") as handle:
        assert hashlib.sha256(handle.read()).hexdigest() == DEFAULT_FONT_SHA256
    assert "app/render/assets" in font_path().replace(os.sep, "/")
    assert missing_glyphs(catalog.CZECH + " Kč €" + NBSP + ELLIPSIS + "0123456789,.-%/") == []
    assert missing_glyphs(chr(0x4E2D)) == [chr(0x4E2D)]                # kontrola, že test umí chybějící glyf poznat
    for name in catalog.CASES:
        for text in catalog.texts(catalog.build(name, "BW")):
            assert missing_glyphs(text) == [], (name, text)


def test_missing_font_is_an_explicit_error_not_a_fallback(monkeypatch):
    from app.render import fonts
    monkeypatch.setattr(fonts, "ASSETS_DIR", "/nonexistent")
    fonts.load_font.cache_clear()
    try:
        with pytest.raises(RenderError) as error:
            _render("price_cs", "BW")
        assert error.value.code == "FONT_MISSING"
    finally:
        monkeypatch.undo()
        fonts.load_font.cache_clear()


def test_czech_price_format():
    assert format_price_cs("29.90", "CZK") == f"29,90{NBSP}Kč"
    assert format_price_cs("1299.90", "CZK") == f"1{NBSP}299,90{NBSP}Kč"
    assert format_price_cs("1234567.5", "CZK") == f"1{NBSP}234{NBSP}567,50{NBSP}Kč"
    assert f"29,90{NBSP}Kč" in catalog.texts(catalog.build("price_cs", "BW"))
    assert f"1{NBSP}299,90{NBSP}Kč" in catalog.texts(catalog.build("price_four_digits", "BW"))
    # Bez `price_format` zůstává dosavadní zápis (žádná existující cenovka se nemění).
    assert "2.90 CZK" in catalog.texts(catalog.build("legacy_device_without_model", "BW"))


def test_promotion_without_end_and_ending_at_midnight():
    without_end = catalog.texts(catalog.build("promo_without_end", "BW"))
    at_midnight = catalog.texts(catalog.build("promo_ends_at_midnight", "BW"))
    assert f"44,90{NBSP}Kč" in without_end and f"59,90{NBSP}Kč" in without_end and "-25 %" in without_end
    # Akce bez konce: žádné datum (prázdný text se nekreslí), popisek "Akce do" zůstává podle šablony.
    assert not any("." in text and text[:2].isdigit() and len(text) == 10 for text in without_end)
    assert "31.12.2026" in at_midnight
    assert _render("promo_without_end", "BW").render_key != _render("promo_ends_at_midnight", "BW").render_key


def test_legal_fields_come_from_the_test_and_render_only_when_filled():
    unit = catalog.build("unit_price", "BW")
    assert (unit.unit_price, unit.unit_price_unit) == ("249.00", "kg")
    assert f"249,00{NBSP}Kč/kg" in catalog.texts(unit)
    discount = catalog.build("discount_with_30d_reference", "BW")
    assert (discount.reference_price_30d, discount.discount_pct) == ("189.90", 21)
    assert {f"189,90{NBSP}Kč", f"{chr(0x2212)}21{NBSP}%", f"74,95{NBSP}Kč/l"} <= set(catalog.texts(discount))   # „−21 %“ (8A-2B-11B)
    fruit = catalog.build("fruit_origin_and_class", "BW")
    assert (fruit.country_of_origin, fruit.quality_class, fruit.variety) == ("Česká republika", "I.", "Jonagold")
    assert {"Česká republika", "I.", "Jonagold"} <= set(catalog.texts(fruit))
    assert "lepek, sezam" in catalog.texts(catalog.build("allergens", "BW"))
    # Nevyplněné pole se nezobrazí: stejná šablona bez zákonných hodnot kreslí jen název a cenu.
    bare = {**catalog.CASES["unit_price"], "legal": None}
    catalog.CASES["_bare"] = bare
    try:
        assert len(catalog.texts(catalog.build("_bare", "BW"))) == 2
    finally:
        del catalog.CASES["_bare"]


@pytest.mark.parametrize("price", [None, "", "0", "0.00", "-1", "abc"])
def test_missing_or_zero_price_never_renders(price):
    """Chybějící cena nebo cena 0 = RenderError PRICE_MISSING; obraz s nulovou cenou nikdy nevznikne."""
    from app.services.render_service import build_render_input
    case = catalog.CASES["price_cs"]
    pricing = catalog._pricing("29.90")
    broken = type(pricing)(**{**{f: getattr(pricing, f) for f in pricing.__slots__}, "effective_price": price})
    with pytest.raises(RenderError) as error:
        build_render_input(case["template"], case["product"], broken, profile=catalog.profile_for(case, "BW"))
    assert error.value.code == "PRICE_MISSING"


def test_legacy_profile_matches_the_pre_2b10_renderer_pixel_for_pixel():
    """Zařízení bez DeviceModel: pipeline dá stejné pixely jako dosavadní render_template (stejný desired otisk)."""
    from app.hardware.content_fingerprint import content_fingerprint
    from app.services.render_service import render_template
    case = catalog.CASES["legacy_device_without_model"]
    pricing = catalog._pricing(*case["price"])
    old_png, _ = render_template(case["template"], case["product"], None, catalog.WIDTH, catalog.HEIGHT, pricing=pricing)
    rendered = _render("legacy_device_without_model", "BW")
    assert rendered.content_fingerprint == content_fingerprint(old_png)
    assert rendered.canonical.data == old_png


def _reference_index(rgb, colors) -> int:
    """Referenční definice kvantizace: nejbližší barva euklidovsky v RGB, při shodě nižší index palety."""
    distances = [sum((a - b) ** 2 for a, b in zip(rgb, color)) for color in colors]
    return distances.index(min(distances))


@pytest.mark.parametrize("palette", sorted(PALETTES))
def test_quantization_matches_the_reference_definition(palette):
    """Kvantizaci počítá Pillow (C). Musí dát totéž co referenční definice: pro mřížku celé RGB krychle,
    pro náhodné barvy, pro hraniční šedé a pro každý pixel golden katalogu. Stejný vstup -> stejný výstup."""
    import random
    from app.hardware.content_fingerprint import content_fingerprint, image_fingerprint
    from app.render.panel import quantize

    colors = [PALETTE_COLORS[name] for name in PALETTES[palette]]
    rng = random.Random(8210)
    samples = [(r, g, b) for r in range(0, 256, 15) for g in range(0, 256, 15) for b in range(0, 256, 15)]
    samples += [(v, v, v) for v in range(256)]
    samples += [(rng.randrange(256), rng.randrange(256), rng.randrange(256)) for _ in range(20000)]
    image = Image.new("RGB", (len(samples), 1))
    image.putdata(samples)
    quantized = quantize(image, palette)
    assert quantized.mode == "P" and quantized.tobytes() == quantize(image, palette).tobytes()
    expected = bytes(_reference_index(rgb, colors) for rgb in samples)
    mismatches = [(samples[i], got, want) for i, (got, want) in enumerate(zip(quantized.tobytes(), expected)) if got != want]
    assert mismatches == [], mismatches[:5]
    assert quantized.getpalette()[:len(colors) * 3] == [channel for color in colors for channel in color]
    for name in catalog.CASES:
        rendered = _render(name, "BW")
        canonical = Image.open(io.BytesIO(rendered.canonical.data)).convert("RGB")
        assert quantize(canonical, palette).tobytes() == bytes(_reference_index(rgb, colors) for rgb in catalog.rgb_pixels(canonical)), name
        # Otisk z rasteru == otisk z jeho PNG (pipeline raster podruhé nedekóduje).
        assert image_fingerprint(canonical) == content_fingerprint(rendered.canonical.data) == rendered.content_fingerprint
