"""
8A-2B-10: palette / panel transform. Kanonický RGB raster -> raster v paletě a orientaci panelu.

- Kvantizace: každý pixel na NEJBLIŽŠÍ barvu palety (euklidovsky v RGB), při shodě vzdálenosti vyhrává
  nižší index palety. BEZ ditheringu: cenovka je text a čárové prvky, dithering by rozmazal hrany
  a zhoršil čitelnost i čtení čárových kódů; práh je navíc triviálně deterministický.
- Rotace: `profile.rotation` stupňů po směru hodin (0/90/180/270), bez interpolace.
- Výstup: PNG s indexovanou paletou (index = pořadí barvy v model.PALETTES[kód]).
"""
from __future__ import annotations

import io
from dataclasses import dataclass

from PIL import Image, ImageMath

from app.render.model import PALETTE_COLORS, PALETTES, RenderError, RenderProfile

_TRANSPOSE = {90: Image.Transpose.ROTATE_270, 180: Image.Transpose.ROTATE_180, 270: Image.Transpose.ROTATE_90}


@dataclass(frozen=True, slots=True)
class PanelImage:
    data: bytes
    format: str
    width: int
    height: int
    palette: str


def _score(name: str, r, g, b):
    """Celočíselné skóre barvy palety pro pixel: 2 * (p . c) - |c|^2, děleno 255. Nejbližší barva v RGB
    (euklidovsky) je ta s NEJVYŠŠÍM skóre — |p|^2 je pro všechny barvy stejné, takže z porovnání vypadne."""
    channels = [band for band, value in zip((r, g, b), PALETTE_COLORS[name]) if value == 255]
    if not channels:
        return None                                       # černá: skóre 0
    total = channels[0]
    for band in channels[1:]:
        total = total + band
    return total * 2 - 255 * len(channels)


def quantize(image: Image.Image, palette: str) -> Image.Image:
    """
    Nejbližší barva palety pro každý pixel (euklidovsky v RGB), při shodě vzdálenosti nižší index palety, bez
    ditheringu. Počítá se celočíselnou aritmetikou nad pásmy (ImageMath, C), ne smyčkou v Pythonu a ne
    `Image.quantize` (ta u hranic rozhoduje jen přibližně). Shodu s referenční definicí hlídá test.
    """
    names = PALETTES[palette]
    r, g, b = image.convert("RGB").split()

    def nearest(args):
        index, best = None, None
        for position, name in enumerate(names):
            score = _score(name, args["r"], args["g"], args["b"])
            if position == 0:
                index, best = args["r"] * 0, (score if score is not None else args["r"] * 0)
                continue
            better = score > best                           # ostře: při shodě zůstává nižší index
            index = index + better * (position - index)
            best = args["max"](best, score)
        return args["convert"](index, "L")

    indexes = ImageMath.lambda_eval(nearest, r=r, g=g, b=b)
    panel = Image.frombytes("P", image.size, indexes.tobytes())
    panel.putpalette([channel for name in names for channel in PALETTE_COLORS[name]])
    return panel


def to_panel(canonical_png: bytes, profile: RenderProfile) -> PanelImage:
    """Kanonický PNG -> panel artefakt. Čistá funkce."""
    try:
        with Image.open(io.BytesIO(canonical_png)) as source:
            image = source.convert("RGB")
    except Exception as exc:  # noqa: BLE001
        raise RenderError("CANONICAL_INVALID", "Kanonický render nejde dekódovat") from exc
    return image_to_panel(image, profile)


def image_to_panel(image: Image.Image, profile: RenderProfile) -> PanelImage:
    """Kanonický RGB raster (už dekódovaný) -> panel artefakt."""
    if image.size != (profile.width, profile.height):
        raise RenderError("CANONICAL_INVALID", f"Kanonický render {image.size} neodpovídá profilu {profile.width}x{profile.height}")
    panel = quantize(image, profile.palette)
    if profile.rotation:
        panel = panel.transpose(_TRANSPOSE[profile.rotation])
    buffer = io.BytesIO()
    panel.save(buffer, format="PNG")
    return PanelImage(data=buffer.getvalue(), format="PNG", width=panel.width, height=panel.height, palette=profile.palette)
