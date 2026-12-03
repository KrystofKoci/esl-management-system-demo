"""
8A-2B-10: vstup renderu a jeho klíč.

`RenderInput` je VŠE, z čeho obraz vzniká: verze šablony, vyřešené hodnoty (cena jako normalizovaný
decimal string + měna, texty prvků, které šablona skutečně zobrazuje), render profil zařízení a verze
rendereru. `render_key` = sha256 kanonického JSON z RenderInput. JEDINÉ místo, kde klíč vzniká.

Kanonický JSON vynechává pole s hodnotou None (i vnořená). Přidání nového VOLITELNÉHO pole s výchozí
hodnotou None proto nezmění render_key žádného existujícího vstupu (test_8a2b10: stabilita klíče).
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, fields, is_dataclass
from decimal import Decimal, InvalidOperation

# Verze kreslicího kódu (canonical.py + panel.py). Zvedá se při změně, která může změnit pixely.
# "2" (8A-2B-11B): text prvku BEZ zadané šířky už nepřeteče přes okraj displeje (zkrátí se s výpustkou / zalomí).
RENDERER_VERSION = "2"

PALETTE_COLORS = {
    "black": (0, 0, 0),
    "white": (255, 255, 255),
    "red": (255, 0, 0),
    "yellow": (255, 255, 0),
}
# Kód palety -> barvy v pevném pořadí (index v panel artefaktu).
PALETTES = {
    "BW": ("black", "white"),
    "BWR": ("black", "white", "red"),
    "BWY": ("black", "white", "yellow"),
    "BWRY": ("black", "white", "red", "yellow"),
}
ROTATIONS = (0, 90, 180, 270)
PRICE_UNITS = ("kg", "l", "100 g", "100 ml", "ks", "m")


class RenderError(Exception):
    """Řízené selhání renderu (chybí profil, font, asset, cena...). Nikdy tichý fallback: volající z něj
    udělá explicitní normalized failure (CONFIG_ERROR / PAYLOAD_UNAVAILABLE) bez kontaktu hardware."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def palette_code(colors) -> str:
    """["black","white","red"] -> "BWR". Neznámá barva nebo paleta bez černé a bílé = chyba profilu."""
    names = {str(c).strip().lower() for c in (colors or ())}
    unknown = names - set(PALETTE_COLORS)
    if unknown:
        raise RenderError("RENDER_PROFILE_INVALID", f"Paleta zařízení obsahuje neznámé barvy: {sorted(unknown)}")
    for code, palette in PALETTES.items():
        if names == set(palette):
            return code
    raise RenderError("RENDER_PROFILE_INVALID", f"Nepodporovaná paleta zařízení: {sorted(names)}")


@dataclass(frozen=True, slots=True)
class RenderProfile:
    """Render profil zařízení: z DeviceModel, u zařízení bez modelu z jeho vlastních rozměrů (legacy)."""
    width: int
    height: int
    palette: str = "BW"
    rotation: int = 0
    render_format: str = "PNG"
    dpi: int | None = None

    def __post_init__(self):
        if not (isinstance(self.width, int) and isinstance(self.height, int) and 0 < self.width <= 4096
                and 0 < self.height <= 4096):
            raise RenderError("RENDER_PROFILE_INVALID", f"Neplatné rozměry displeje: {self.width}x{self.height}")
        if self.palette not in PALETTES:
            raise RenderError("RENDER_PROFILE_INVALID", f"Neznámá paleta: {self.palette!r}")
        if self.rotation not in ROTATIONS:
            raise RenderError("RENDER_PROFILE_INVALID", f"Neplatná rotace: {self.rotation!r}")
        if not self.render_format:
            raise RenderError("RENDER_PROFILE_INVALID", "Profil nemá render_format")


@dataclass(frozen=True, slots=True)
class RenderElement:
    """Jeden VIDITELNÝ prvek šablony s už vyřešeným textem. `kind`: TEXT | BOX (zástupný rámeček)."""
    kind: str
    x: int | float
    y: int | float
    text: str = ""
    width: int | float | None = None
    height: int | float | None = None
    size: int | None = None
    alignment: str | None = None
    wrap: bool | None = None        # True = zalomit do šířky (a výšky) prvku místo zmenšování
    source_type: str | None = None  # původní typ prvku šablony (TEXT, PRICE, QR...)


@dataclass(frozen=True, slots=True)
class RenderInput:
    template_version_id: str
    elements: tuple[RenderElement, ...]
    profile: RenderProfile
    price: str                      # normalizovaný decimal string ("29.90"), viz normalize_price
    currency: str
    background: str = "WHITE"
    renderer_version: str = RENDERER_VERSION
    # --- zákonná pole (doplněk 8A-2B-10, plní až 8A-2B-11B); None = nezobrazovat a nevstupuje do klíče
    unit_price: str | None = None
    unit_price_unit: str | None = None
    reference_price_30d: str | None = None
    discount_pct: int | None = None
    country_of_origin: str | None = None
    quality_class: str | None = None
    variety: str | None = None
    allergens: tuple[str, ...] | None = None

    def __post_init__(self):
        if not self.template_version_id:
            raise RenderError("TEMPLATE_VERSION_MISSING", "Render nemá verzi šablony")
        if self.unit_price_unit is not None and self.unit_price_unit not in PRICE_UNITS:
            raise RenderError("RENDER_INPUT_INVALID", f"Neznámá jednotka jednotkové ceny: {self.unit_price_unit!r}")
        normalize_price(self.price)  # chybějící / nulová cena nikdy nedojde k rendereru


def normalize_price(value) -> str:
    """Cena jako decimal string na 2 místa. Chybějící, neplatná nebo nekladná cena = RenderError
    (nikdy nulová cena na cenovce)."""
    if value is None or value == "":
        raise RenderError("PRICE_MISSING", "Cenovku nelze vykreslit: chybí cena")
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise RenderError("PRICE_MISSING", f"Cenovku nelze vykreslit: neplatná cena {value!r}") from exc
    if not amount.is_finite() or amount <= 0:
        raise RenderError("PRICE_MISSING", f"Cenovku nelze vykreslit: cena {amount} není kladná")
    return str(amount.quantize(Decimal("0.01")))


def _canonical(value):
    """Struktura pro kanonický JSON: dataclass -> dict, None se vynechává, tuple -> list."""
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: _canonical(getattr(value, f.name)) for f in fields(value) if getattr(value, f.name) is not None}
    if isinstance(value, dict):
        return {str(k): _canonical(v) for k, v in value.items() if v is not None}
    if isinstance(value, (list, tuple)):
        return [_canonical(v) for v in value]
    if isinstance(value, Decimal):
        return str(value)
    return value


def canonical_payload(render_input: RenderInput) -> dict:
    """RenderInput jako JSON-serializovatelná struktura (ukládá se k CANONICAL artefaktu)."""
    return _canonical(render_input)


def canonical_json(render_input: RenderInput) -> str:
    return json.dumps(canonical_payload(render_input), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def render_key(render_input: RenderInput) -> str:
    """sha256 kanonického JSON. Jediné místo v kódu, kde render_key vzniká."""
    return hashlib.sha256(canonical_json(render_input).encode("utf-8")).hexdigest()
