"""
8A-2B-10: render profil zařízení (rozměry, paleta, rotace, formát).

Zdroj je DeviceModel (master specifikace §9/§10) — ne klientský request. Zařízení BEZ `device_model_id`
použije dosavadní zdroj (vlastní `display_width` / `display_height` / `display_colors`) a jeho profil
je označený jako legacy; `device_model_id` se nikdy nedoplňuje automaticky.

Chybějící nebo neplatný profil modelu je explicitní chyba (RenderError RENDER_PROFILE_INVALID /
DEVICE_MODEL_MISSING), žádný tichý fallback na rozměry zařízení.
"""
from __future__ import annotations

import threading
import time

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.esl import ESLDevice
from app.models.hardware import ESLDeviceModel
from app.render.model import RenderError, RenderProfile, palette_code

LEGACY_WIDTH, LEGACY_HEIGHT = 296, 128
MODEL_CACHE_TTL_SECONDS = 60.0

# Katalog modelů je globální a mění se zřídka: profil modelu se v procesu pamatuje (žádný dotaz na
# zařízení v hot path).
_models: dict = {}
_models_lock = threading.Lock()


def legacy_palette(display_colors) -> str:
    """Paleta zařízení bez modelu z jeho `display_colors` (neznámé hodnoty se ignorují jako dosud)."""
    names = {str(color).strip().lower() for color in (display_colors or ())}
    return "BW" + ("R" if "red" in names else "") + ("Y" if "yellow" in names else "")


def legacy_profile(device: ESLDevice) -> RenderProfile:
    return RenderProfile(
        width=device.display_width or LEGACY_WIDTH, height=device.display_height or LEGACY_HEIGHT,
        palette=legacy_palette(device.display_colors),
    )


def profile_of_model(model: ESLDeviceModel) -> RenderProfile:
    rotation = (model.capabilities or {}).get("rotation", 0)
    if not model.render_format:
        raise RenderError("RENDER_PROFILE_INVALID", f"Model {model.external_model_code} nemá render_format")
    return RenderProfile(
        width=model.display_width, height=model.display_height, palette=palette_code(model.color_palette),
        rotation=rotation, render_format=model.render_format, dpi=model.dpi,
    )


def forget_models() -> None:
    with _models_lock:
        _models.clear()


def is_legacy(device: ESLDevice) -> bool:
    return device.device_model_id is None


def render_profile_of(db: Session, device: ESLDevice) -> RenderProfile:
    """Profil pro render obsahu zařízení. Vyhazuje RenderError, když profil modelu chybí nebo je neplatný."""
    model_id = device.device_model_id
    if model_id is None:
        return legacy_profile(device)
    with _models_lock:
        entry = _models.get(model_id)
    if entry is not None and time.monotonic() - entry[0] <= MODEL_CACHE_TTL_SECONDS:
        return entry[1]
    model = db.execute(select(ESLDeviceModel).where(ESLDeviceModel.id == model_id)).scalar_one_or_none()
    if model is None:
        raise RenderError("DEVICE_MODEL_MISSING", "Model zařízení neexistuje")
    profile = profile_of_model(model)
    with _models_lock:
        _models[model_id] = (time.monotonic(), profile)
    return profile
