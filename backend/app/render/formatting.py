"""
8A-2B-10 (doplněk): prezentační zápis ceny pro český trh (desetinná čárka, nezlomitelná mezera
jako oddělovač tisíců a před měnou), např. 29,90 Kč.

Jen ZÁPIS už vyřešené částky. Žádné cenové pravidlo tu není: částku, slevu ani jednotkovou cenu
počítá pricing vrstva. Šablona si zápis vyžádá prvkem `"price_format": "cs"`; bez něj zůstává
dosavadní zápis 29.90 CZK.
"""
from __future__ import annotations

from decimal import Decimal

NBSP = chr(0xA0)
_CURRENCY_SYMBOLS = {"CZK": "Kč", "EUR": chr(0x20AC)}


def format_price_cs(amount, currency: str) -> str:
    value = Decimal(str(amount)).quantize(Decimal("0.01"))
    sign = "-" if value < 0 else ""
    whole, _, cents = f"{abs(value):.2f}".partition(".")
    groups = []
    while len(whole) > 3:
        groups.insert(0, whole[-3:])
        whole = whole[:-3]
    groups.insert(0, whole)
    symbol = _CURRENCY_SYMBOLS.get((currency or "").upper(), currency or "")
    text = f"{sign}{NBSP.join(groups)},{cents}"
    return f"{text}{NBSP}{symbol}" if symbol else text
