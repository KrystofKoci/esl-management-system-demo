"""
Abstraktní ESL adapter interface (spec bod 2).

KRITICKÉ PRAVIDLO: nikde v backendu mimo tento modul a jeho implementace
nesmí existovat logika typu "pokud je zařízení Minew, udělej X".
Business logika (routers, services, joby) volá VŽDY jen tyto obecné operace.

KRITICKÉ PRAVIDLO PRO DESIRED/ACTUAL STATE:
`update_display()` pouze ODESÍLÁ příkaz. Jeho `success=True` znamená
"gateway/zařízení přijalo příkaz", NIKOLI "zařízení potvrzeně zobrazuje
požadovaný obsah". Actual state smí být v databázi nastaven POUZE na
základě `refresh_status()` / `get_status()`, které vrací nezávisle
zjištěný (readback) stav zařízení v `DeviceStatusResult.reported_state`.
Volající kód (services/esl_update_service.py) toto pravidlo dodržuje —
nikdy nesmí nastavit actual_price přímo z toho, co bylo odesláno.
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any


@dataclass
class DeviceStatusResult:
    status: str  # ONLINE | OFFLINE | LOW_BATTERY | ERROR | UPDATING | UNKNOWN
    battery_percentage: int | None = None
    battery_voltage: float | None = None
    signal_strength: int | None = None  # RSSI v dBm, pokud dostupné
    last_seen: str | None = None
    # Nezávisle zjištěný ("readback") obsah, který zařízení aktuálně zobrazuje.
    # Toto je JEDINÝ legitimní zdroj pro aktualizaci actual_state v databázi.
    # Např. {"price": 34.90, "currency": "CZK", "render_checksum": "..."}
    reported_state: dict[str, Any] | None = None
    raw: dict[str, Any] | None = None


@dataclass
class OperationResult:
    """Výsledek příkazu (odeslání). Nikdy negarantuje, že zařízení příkaz skutečně provedlo."""
    success: bool
    message: str = ""
    error_code: str | None = None
    raw: dict[str, Any] | None = None


class ESLAdapter(ABC):
    """Musí být implementováno každým konkrétním adaptérem (Simulator, BluetoothSIG, Minew, ...)."""

    adapter_type: str = "base"

    @abstractmethod
    def connect(self, hardware_id: str, metadata: dict) -> OperationResult:
        """Zaregistruje/spáruje zařízení s backendem. U BLE adaptérů odpovídá párování/bind."""
        ...

    @abstractmethod
    def disconnect(self, hardware_id: str) -> OperationResult:
        """Odregistruje zařízení (např. při vyřazení z provozu)."""
        ...

    @abstractmethod
    def get_status(self, hardware_id: str) -> DeviceStatusResult:
        """Vrátí POSLEDNÍ ZNÁMÝ stav (může být z cache/posledního heartbeatu, nemusí být čerstvý)."""
        ...

    @abstractmethod
    def update_display(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG") -> OperationResult:
        """Odešle obsah k zobrazení. Vrací pouze potvrzení PŘIJETÍ příkazu, ne jeho provedení."""
        ...

    @abstractmethod
    def refresh_status(self, hardware_id: str) -> DeviceStatusResult:
        """
        Vynutí ČERSTVÉ, nezávislé přečtení stavu ze zařízení (readback).
        Toto je jediná metoda, jejíž výsledek smí zapsat actual_state v DB.
        """
        ...

    @abstractmethod
    def identify(self, hardware_id: str) -> OperationResult:
        """Vizuálně odliší zařízení (blikání/LED) pro fyzické dohledání na regálu."""
        ...

    @abstractmethod
    def get_capabilities(self, hardware_id: str) -> dict[str, Any]:
        """Deklarované schopnosti zařízení (spec bod 12) — frontend/backend na nich staví UI."""
        ...

    def reboot(self, hardware_id: str) -> OperationResult:
        """Volitelné — pouze pokud hardware podporuje (spec bod 2)."""
        return OperationResult(success=False, error_code="NOT_SUPPORTED", message="Reboot není podporován tímto adaptérem")

    def update_firmware(self, hardware_id: str, firmware_bytes: bytes) -> OperationResult:
        """Volitelné — pouze pokud hardware podporuje OTA (spec bod 2)."""
        return OperationResult(success=False, error_code="NOT_SUPPORTED", message="OTA update není podporován tímto adaptérem")
