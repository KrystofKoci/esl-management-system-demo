"""
8A-2B-10: kanonický render. RenderInput -> PNG (RGB) v rozlišení profilu.

Deterministický: stejný vstup dá bajtově stejný výstup (font z repa, žádný čas ani metadata v obrázku,
žádný přístup k DB ani k hodinám). Kreslicí kód je tentýž, který do 2B-10 žil v
render_service.render_template; ten ho teď volá, takže obraz existujících zařízení (a tím i
desired_fingerprint) zůstává stejný.
"""
from __future__ import annotations

import io

from PIL import Image, ImageDraw

from app.render.fonts import load_font
from app.render.model import RenderElement, RenderError, RenderInput

DEFAULT_FONT_SIZE = 12
MIN_FONT_SIZE = 8
ELLIPSIS = chr(0x2026)

# Jen tři sémantická pozadí; čisté primární barvy (stabilní v pixelových testech i po kvantizaci).
BACKGROUND_RGB = {"WHITE": (255, 255, 255), "YELLOW": (255, 255, 0), "RED": (255, 0, 0)}
# Kontrast textu: černá na bílé/žluté, bílá na červené.
TEXT_RGB_FOR_BACKGROUND = {"WHITE": (0, 0, 0), "YELLOW": (0, 0, 0), "RED": (255, 255, 255)}


def _ellipsize(draw, text: str, font, width) -> str:
    while len(text) > 1 and draw.textlength(text + ELLIPSIS, font=font) > width:
        text = text[:-1]
    return text.rstrip() + ELLIPSIS


def _draw_single_line(draw, element: RenderElement, fill, canvas_width: int) -> None:
    """Text s respektem k `size` a `alignment`. Co se nevejde do `width`, se zmenší (min. MIN_FONT_SIZE)
    a pak zkrátí s výpustkou: dlouhý název ani cena nepřeteče přes šířku prvku.
    8A-2B-11B: prvek BEZ zadané šířky má k dispozici místo do pravého okraje displeje; delší text se zkrátí
    s výpustkou (velikost písma se nemění). Text, který se vejde, se kreslí bajtově stejně jako dřív."""
    text = element.text
    size = element.size or DEFAULT_FONT_SIZE
    width = element.width or 0
    font = load_font(size)
    if not width:
        room = canvas_width - element.x
        if room > 0 and draw.textlength(text, font=font) > room:
            text = _ellipsize(draw, text, font, room)
    if width:
        while size > MIN_FONT_SIZE and draw.textlength(text, font=font) > width:
            size -= 1
            font = load_font(size)
        if draw.textlength(text, font=font) > width:
            text = _ellipsize(draw, text, font, width)
    x = element.x
    if width and element.alignment in ("right", "center"):
        free = max(0.0, width - draw.textlength(text, font=font))
        x += free if element.alignment == "right" else free / 2
    draw.text((x, element.y), text, fill=fill, font=font)


def fits_at(text: str, size: int | None, width, min_size: int) -> bool:
    """8A-2B-11BP: vejde se text do `width` písmem NEJMÉNĚ `min_size` px? Stejné měření, jaké používá kreslení
    (zmenšování písma do šířky prvku). Písmo prvku menší než minimum = nevejde se (šablona je pod minimem)."""
    if (size or DEFAULT_FONT_SIZE) < min_size:
        return False
    return not width or load_font(min_size).getlength(text) <= width


def _overflows(draw, element: RenderElement, canvas_width: int) -> bool:
    """Přetéká text prvku bez zadané šířky přes pravý okraj displeje?"""
    room = canvas_width - element.x
    return room > 0 and draw.textlength(element.text, font=load_font(element.size or DEFAULT_FONT_SIZE)) > room


def _wrap_lines(draw, text: str, font, width) -> list[str]:
    lines, current = [], ""
    for word in text.split():
        candidate = f"{current} {word}" if current else word
        if not current or draw.textlength(candidate, font=font) <= width:
            current = candidate
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def _draw_wrapped(draw, element: RenderElement, fill, width, max_height=None) -> None:
    """Zalomení po slovech do šířky prvku; řádky nad výšku prvku se useknou a poslední viditelný
    dostane výpustku. Slovo delší než řádek se zkrátí s výpustkou. Nikdy nepřeteče šířku ani výšku.
    `width` / `max_height` = místo prvku; u prvku bez zadané šířky místo do okraje displeje (8A-2B-11B)."""
    size = element.size or DEFAULT_FONT_SIZE
    font = load_font(size)
    line_height = size + max(2, size // 5)
    max_lines = max(1, int((element.height or max_height or line_height) // line_height))
    lines = _wrap_lines(draw, element.text, font, width)
    truncated = len(lines) > max_lines
    lines = lines[:max_lines]
    for index, line in enumerate(lines):
        last = index == len(lines) - 1
        if last and truncated and draw.textlength(line + ELLIPSIS, font=font) <= width:
            line = line + ELLIPSIS
        elif draw.textlength(line, font=font) > width or (last and truncated):
            line = _ellipsize(draw, line, font, width)
        x = element.x
        if element.alignment in ("right", "center"):
            free = max(0.0, width - draw.textlength(line, font=font))
            x += free if element.alignment == "right" else free / 2
        draw.text((x, element.y + index * line_height), line, fill=fill, font=font)


def draw_elements(width: int, height: int, background: str, elements) -> Image.Image:
    """Společné kreslení pro kanonický render i pro render_service.render_template."""
    bg_rgb = BACKGROUND_RGB.get(background, BACKGROUND_RGB["WHITE"])
    text_rgb = TEXT_RGB_FOR_BACKGROUND.get(background, TEXT_RGB_FOR_BACKGROUND["WHITE"])
    image = Image.new("RGB", (width, height), color=bg_rgb)
    draw = ImageDraw.Draw(image)
    for element in elements:
        if element.kind == "BOX":
            # Zástupný rámeček grafického prvku (IMAGE / QR / BARCODE).
            if element.width is None or element.height is None:
                raise RenderError("TEMPLATE_INVALID", "Grafický prvek šablony nemá rozměry")
            draw.rectangle([element.x, element.y, element.x + element.width, element.y + element.height], outline="black")
        elif element.text:
            if element.wrap and element.width:
                _draw_wrapped(draw, element, text_rgb, element.width)
            elif element.wrap and not element.width and _overflows(draw, element, width):
                # 8A-2B-11B: zalamovaný prvek bez šířky, jehož text přetéká, se láme do okraje displeje (a nejvýš
                # do jeho spodní hrany). Text, který se vejde, jde beze změny větví níže.
                _draw_wrapped(draw, element, text_rgb, width - element.x, max_height=height - element.y)
            else:
                _draw_single_line(draw, element, text_rgb, width)
    return image


def encode_png(image: Image.Image) -> bytes:
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


def render_canonical_image(render_input: RenderInput) -> Image.Image:
    """RenderInput -> RGB raster (profil.width x profil.height). Čistá funkce."""
    profile = render_input.profile
    return draw_elements(profile.width, profile.height, render_input.background, render_input.elements)


def render_canonical(render_input: RenderInput) -> bytes:
    """RenderInput -> PNG bajty kanonického rasteru. Čistá funkce."""
    return encode_png(render_canonical_image(render_input))
