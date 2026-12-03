"""
8A-2B-10: rozhraní vendor encoderu (poslední krok render pipeline).

    canonical render -> palette/panel transform -> WireEncoder.encode -> wire artifact

Encoder žije v ADAPTER vrstvě (app/adapters/esl/encoders.py) a zná jen wire formát výrobce: dostane
hotové rastry a profil, nikdy produkt, cenu, kampaň ani šablonu (test_8a2b10 hlídá i jeho importy).
Jádro vendor encodery neimportuje: adaptér encoder deklaruje v `ProviderCapabilities.encoder_key /
encoder_version` a vydá ho metodou `wire_encoder()`; jádro se k němu dostane přes registry adaptérů
(`encoder_for`). `encoder_key` + `encoder_version` jsou součástí identity WIRE artefaktu: změna wire
formátu = nová verze = nové artefakty, staré zůstávají platné pro operace, které na ně odkazují.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field

from app.hardware.contracts import EncodedPayload


class EncoderNotSupported(Exception):
    """Adaptér wire formát (zatím) neumí vyrobit. Normalized failure NOT_SUPPORTED, bez kontaktu hardware."""

    code = "NOT_SUPPORTED"

    def __init__(self, message: str = "Encoder není implementován"):
        super().__init__(message)
        self.message = message


@dataclass(frozen=True, slots=True)
class EncoderInput:
    """Vše, co encoder smí znát: rastry a technický profil. Žádná business data."""
    canonical: bytes = field(repr=False)   # RGB PNG v logické orientaci (před rotací)
    canonical_format: str
    # Indexovaný PNG v paletě a orientaci panelu. None, když encoder panel nedeklaruje (`consumes_panel`).
    panel: bytes | None = field(repr=False)
    panel_format: str
    width: int                             # rozměry panel rastru
    height: int
    palette: str
    rotation: int
    render_format: str


class WireEncoder(ABC):
    encoder_key: str
    encoder_version: str
    # 8A-2B-9B: encoder, který kóduje z PANEL rastru (paleta + orientace panelu), to deklaruje; pipeline pak
    # PANEL vyrobí a uloží. Encoder, který posílá kanonický obraz (simulátor), ho nepotřebuje a nevzniká.
    consumes_panel: bool = False

    @abstractmethod
    def encode(self, source: EncoderInput) -> EncodedPayload:
        """Rastry -> wire payload. ČISTÁ funkce: žádná síť, DB, Redis, hodiny ani mutace vstupu."""


def encoder_for(adapter_key: str | None) -> WireEncoder | None:
    """Encoder adaptéru podle klíče, nebo None (neznámý adaptér / adaptér bez encoderu)."""
    if not adapter_key:
        return None
    from app.hardware.registry import UnknownAdapterError, get_registered_adapter

    try:
        adapter = get_registered_adapter(adapter_key)
    except UnknownAdapterError:
        return None
    factory = getattr(adapter, "wire_encoder", None)
    return factory() if callable(factory) else None
