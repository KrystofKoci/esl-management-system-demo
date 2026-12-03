"""
SEC-PROD-3: jednotná password policy (vytvoření uživatele, změna hesla, admin reset,
production seed).

- minimum 12 znaků (Unicode code points),
- maximum 72 BAJTŮ v UTF-8 — bcrypt tiše ignoruje vše za 72. bajtem, takže delší heslo by
  dávalo falešný pocit síly (a dvě různá dlouhá hesla se stejným prefixem by byla ekvivalentní),
- žádný NUL znak, ne jen whitespace,
- 8A-2B-12A: ne běžné heslo (app/core/common_passwords.py) ani triviálně odvozené — viz `is_common_password`.
Záměrně bez povinné kombinace velká/malá/číslo/symbol (délka + bcrypt + rate limiting).
"""
from __future__ import annotations

from app.core.common_passwords import COMMON_BASES, COMMON_PASSWORDS

MIN_LENGTH = 12
MAX_BYTES = 72


class PasswordPolicyError(ValueError):
    """Zpráva je bezpečná pro klienta (nikdy neobsahuje heslo)."""


def validate_password(password: str) -> str:
    if not isinstance(password, str):
        raise PasswordPolicyError("Heslo musí být text.")
    if "\x00" in password:
        raise PasswordPolicyError("Heslo obsahuje nepovolený znak.")
    if not password.strip():
        raise PasswordPolicyError("Heslo nesmí být prázdné.")
    if len(password) < MIN_LENGTH:
        raise PasswordPolicyError(f"Heslo musí mít alespoň {MIN_LENGTH} znaků.")
    if len(password.encode("utf-8")) > MAX_BYTES:
        raise PasswordPolicyError(
            f"Heslo je příliš dlouhé (maximálně {MAX_BYTES} bajtů v UTF-8 — omezení algoritmu bcrypt)."
        )
    if is_common_password(password):
        raise PasswordPolicyError("Heslo je příliš běžné nebo snadno uhodnutelné. Zvolte jiné.")
    return password


_SUBSTITUTIONS = str.maketrans({"0": "o", "1": "l", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a", "$": "s"})


def is_common_password(password: str) -> bool:
    """8A-2B-12A: je heslo běžné nebo triviálně odvozené? Platí jen pro NOVÁ hesla (vytvoření, změna, reset) —
    stávající hesla zůstávají platná a kontrola se uplatní při jejich příští změně.

    Běžné = (a) je v seznamu běžných hesel, (b) jeden znak nebo krátký blok (≤ 4 znaky) pořád dokola,
    (c) souvislá řada číslic nebo písmen (123456…, abcdef…, i pozpátku), (d) běžný ZÁKLAD (i opakovaný a se záměnami
    typu p@ssw0rd) obalený jen číslicemi a znaménky."""
    lowered = password.casefold()
    if lowered in COMMON_PASSWORDS:
        return True
    for size in range(1, 5):
        block = lowered[:size]
        if block and (block * (len(lowered) // size + 1))[:len(lowered)] == lowered:
            return True
    codes = [ord(char) for char in lowered]
    steps = {b - a for a, b in zip(codes, codes[1:])}
    if lowered.isalnum() and steps in ({1}, {-1}):
        return True
    letters = "".join(char for char in lowered if char.isalpha())
    plain = "".join(char for char in lowered.translate(_SUBSTITUTIONS) if char.isalpha())
    for candidate in {letters, plain}:
        if candidate and _only_bases(candidate):
            return True
    return False


def _only_bases(text: str, _depth: int = 0) -> bool:
    """Jde `text` beze zbytku složit z běžných základů (např. `hesloheslo`, `adminpassword`)?"""
    if not text:
        return True
    if _depth > 6:
        return False
    return any(text.startswith(base) and _only_bases(text[len(base):], _depth + 1) for base in COMMON_BASES)
