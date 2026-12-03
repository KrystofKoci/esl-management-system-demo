"""
8A-2B-10: vendor encodery (adapter vrstva). Znají jen wire formát, nikdy pricing.

- SimulatorEncoder: virtuální displej simulátoru je plnobarevný a zobrazuje kanonický PNG beze změny.
  Wire payload je proto bajtově kanonický render; readback simulátoru tak dál dokládá otisk ve stejném
  prostoru jako `desired_fingerprint` (žádná změna otisků při nasazení 2B-10).
- MinewEncoder: STUB. Wire formát Minew není z oficiální dokumentace znám (viz minew.py), takže encoder
  vrací NOT_SUPPORTED a nic nevymýšlí.
"""
from __future__ import annotations

import hashlib

from app.hardware.contracts import EncodedPayload
from app.hardware.encoding import EncoderInput, EncoderNotSupported, WireEncoder


class SimulatorEncoder(WireEncoder):
    encoder_key = "simulator.png"
    encoder_version = "1"

    def encode(self, source: EncoderInput) -> EncodedPayload:
        if source.canonical_format.upper() != "PNG":
            raise ValueError(f"Simulátor přijímá jen PNG, ne {source.canonical_format!r}")
        return EncodedPayload(data=source.canonical, format="PNG", checksum=hashlib.sha256(source.canonical).hexdigest())


class MinewEncoder(WireEncoder):
    encoder_key = "minew.stub"
    encoder_version = "0"
    consumes_panel = True               # skutečný e-paper kóduje z rastru v paletě panelu

    def encode(self, source: EncoderInput) -> EncodedPayload:
        raise EncoderNotSupported("Minew encoder není implementován: chybí oficiální dokumentace wire formátu")
