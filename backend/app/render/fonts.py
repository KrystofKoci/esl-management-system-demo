"""
8A-2B-10: fonty rendereru jsou V REPU (app/render/assets). Žádný fallback na systémové fonty ani na
vestavěný font Pillow: chybějící soubor je explicitní chyba (RenderError FONT_MISSING), jinak by se
obraz i jeho otisk tiše změnil podle toho, co je zrovna na stroji nainstalované.

DejaVuSansMono.ttf je bajtově stejný soubor, který renderer používal před 2B-10 (přibalený
v python-barcode 0.15.1), takže existující obrazy a otisky se nemění.
"""
from __future__ import annotations

import os
from functools import lru_cache

from PIL import ImageFont

from app.render.model import RenderError

ASSETS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")
DEFAULT_FONT = "DejaVuSansMono.ttf"
DEFAULT_FONT_SHA256 = "bfbe45fbaa14012ff2822b3fac678b89bdd655770aac196bda9ccd8ba4b31d0b"
_PROBE_SIZE = 24


def font_path(name: str = DEFAULT_FONT) -> str:
    path = os.path.join(ASSETS_DIR, name)
    if not os.path.isfile(path):
        raise RenderError("FONT_MISSING", f"Font rendereru {name} chybí v app/render/assets")
    return path


@lru_cache(maxsize=64)
def load_font(size: int, name: str = DEFAULT_FONT) -> ImageFont.FreeTypeFont:
    try:
        return ImageFont.truetype(font_path(name), size)
    except OSError as exc:
        raise RenderError("FONT_MISSING", f"Font rendereru {name} nejde načíst") from exc


@lru_cache(maxsize=4)
def _notdef_bitmap(name: str) -> bytes:
    # Nejvyšší kódový bod Unicode není přiřazený znak: font pro něj vrací glyf .notdef.
    return bytes(load_font(_PROBE_SIZE, name).getmask(chr(0x10FFFF)))


def missing_glyphs(text: str, name: str = DEFAULT_FONT) -> list[str]:
    """Znaky, pro které font nemá glyf (vykreslily by se náhradním .notdef). Bílé znaky se nepočítají."""
    font = load_font(_PROBE_SIZE, name)
    notdef = _notdef_bitmap(name)
    return sorted({ch for ch in text if not ch.isspace() and bytes(font.getmask(ch)) == notdef})
