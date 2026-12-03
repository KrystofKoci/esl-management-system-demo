"""
Gateway abstrakce (spec bod 28-29). Gateway běží fyzicky v prodejně a mluví
lokálně s ESL (BLE/jiný protokol); s backendem komunikuje přes bezpečné API.

Výpadek internetu v prodejně NESMÍ znamenat okamžitý výpadek ESL — backend
eviduje DESIRED STATE, gateway si drží lokální frontu a po obnovení spojení
provede synchronizaci (spec bod 28, 37).

Toto je čistě rozhraní/kontrakt pro `gateway_client` používaný adaptéry
(`BluetoothSigESLAdapter`, `HanshowOpenSourceAdapter`) — konkrétní transport
(HTTP/MQTT/WebSocket) se doplní až podle zvoleného hardware.
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from app.adapters.esl.base import DeviceStatusResult, OperationResult


@dataclass
class GatewayInfo:
    gateway_id: str
    store_id: str
    is_online: bool
    last_heartbeat: str | None
    firmware_version: str | None = None


class GatewayClient(ABC):
    """
    Implementuje konkrétní transport ke gateway zařízení v prodejně.
    Adaptéry (Bluetooth SIG, Hanshow) tuto třídu injektují a volají pouze
    tyto obecné operace — nikdy přímo BLE/proprietární protokol.
    """

    @abstractmethod
    def get_gateway_info(self, store_id: str) -> GatewayInfo: ...

    @abstractmethod
    def discover_devices(self, store_id: str) -> list[str]:
        """Vrátí seznam hardware_id zařízení, která gateway v dosahu vidí."""
        ...

    @abstractmethod
    def register_device(self, hardware_id: str, metadata: dict) -> OperationResult: ...

    @abstractmethod
    def get_device_status(self, hardware_id: str) -> DeviceStatusResult: ...

    @abstractmethod
    def get_battery_status(self, hardware_id: str) -> DeviceStatusResult: ...

    @abstractmethod
    def send_image(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG") -> OperationResult:
        """
        Zařadí obraz do LOKÁLNÍ fronty gateway. Pokud je gateway offline,
        implementace musí požadavek uložit a odeslat po obnovení spojení —
        volající (backend) na to nesmí spoléhat synchronně.
        """
        ...

    @abstractmethod
    def refresh_display(self, hardware_id: str) -> OperationResult: ...

    @abstractmethod
    def identify_device(self, hardware_id: str) -> OperationResult: ...

    @abstractmethod
    def synchronize_device(self, hardware_id: str) -> OperationResult:
        """Vynutí porovnání desired vs actual state pro dané zařízení a doražení rozdílu."""
        ...

    def enqueue_offline(self, hardware_id: str, payload: dict[str, Any]) -> OperationResult:
        """Volitelné: explicitní zápis do lokální offline fronty gateway."""
        return OperationResult(success=False, error_code="NOT_SUPPORTED")

    def get_queue_status(self, store_id: str) -> dict[str, Any]:
        """Volitelné: kolik položek čeká v lokální frontě gateway na doručení."""
        return {"pending": None}
