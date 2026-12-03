"""
8A-2B-10: celá pipeline jako ČISTÁ funkce.

    render_artifacts(RenderInput, encoder) -> RenderedSet(canonical, panel, wire)

Žádná databáze, žádná HardwareOperation, žádné odeslání, žádné hodiny. Ukládání řeší ArtifactStore
(app/services/artifact_service.py); shadow mód (8A-2B-11) tuhle funkci volá bez dispatch.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

from app.hardware.content_fingerprint import image_fingerprint
from app.hardware.encoding import EncoderInput, WireEncoder
from app.render.canonical import encode_png, render_canonical_image
from app.render.model import RenderInput, canonical_payload, render_key
from app.render.panel import image_to_panel

KIND_CANONICAL = "CANONICAL"
KIND_PANEL = "PANEL"
KIND_WIRE = "WIRE"


@dataclass(frozen=True, slots=True)
class Rendered:
    """Jeden výstup pipeline (ještě neuložený artefakt)."""
    kind: str
    data: bytes
    format: str
    width: int
    height: int
    palette: str
    content_hash: str               # sha256 hex bajtů `data`
    encoder_key: str | None = None  # jen WIRE
    encoder_version: str | None = None


@dataclass(frozen=True, slots=True)
class RenderedSet:
    render_key: str
    content_fingerprint: str        # otisk kanonických PIXELŮ = prostor desired_fingerprint
    render_input: dict              # kanonický JSON vstupu (diagnostika: cena vs. render)
    canonical: Rendered
    panel: Rendered | None = None   # jen když ho encoder deklaruje (`consumes_panel`) nebo si ho volající vyžádá
    wire: Rendered | None = None


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def panel_size(profile) -> tuple[int, int]:
    """Rozměry rastru v orientaci panelu (rotace o 90 / 270° prohodí šířku a výšku)."""
    return (profile.height, profile.width) if profile.rotation in (90, 270) else (profile.width, profile.height)


def encode_wire(render_input: RenderInput, canonical: bytes, panel: Rendered | None, encoder: WireEncoder) -> Rendered:
    profile = render_input.profile
    width, height = panel_size(profile)
    payload = encoder.encode(EncoderInput(
        canonical=canonical, canonical_format="PNG", panel=panel.data if panel is not None else None,
        panel_format=panel.format if panel is not None else "PNG",
        width=width, height=height, palette=profile.palette, rotation=profile.rotation,
        render_format=profile.render_format,
    ))
    return Rendered(KIND_WIRE, payload.data, payload.format, width, height, profile.palette,
                    _sha(payload.data), encoder.encoder_key, encoder.encoder_version)


def render_panel(image, profile) -> Rendered:
    panel_image = image_to_panel(image, profile)
    return Rendered(KIND_PANEL, panel_image.data, panel_image.format, panel_image.width, panel_image.height,
                    panel_image.palette, _sha(panel_image.data))


def render_artifacts(render_input: RenderInput, encoder: WireEncoder | None = None, *,
                     with_panel: bool | None = None) -> RenderedSet:
    """
    RenderInput -> artefakty. Vyhazuje RenderError / EncoderNotSupported; nikdy nevrací částečný nebo náhradní
    výsledek.

    PANEL vzniká jen na vyžádání (8A-2B-9B): když ho encoder deklaruje (`consumes_panel`), když si ho volající
    řekne (`with_panel=True`), nebo když encoder není zadaný (náhled, shadow porovnání, golden testy). Simulátor
    posílá kanonický PNG, takže v hot path PANEL nevzniká — obraz ani otisk se tím nemění.
    """
    profile = render_input.profile
    image = render_canonical_image(render_input)          # raster se dekóduje jen jednou: PNG, otisk i panel z něj
    canonical = encode_png(image)
    if with_panel is None:
        with_panel = encoder is None or bool(getattr(encoder, "consumes_panel", False))
    panel = render_panel(image, profile) if with_panel else None
    return RenderedSet(
        render_key=render_key(render_input),
        content_fingerprint=image_fingerprint(image),
        render_input=canonical_payload(render_input),
        canonical=Rendered(KIND_CANONICAL, canonical, "PNG", profile.width, profile.height, "RGB", _sha(canonical)),
        panel=panel,
        wire=encode_wire(render_input, canonical, panel, encoder) if encoder is not None else None,
    )
