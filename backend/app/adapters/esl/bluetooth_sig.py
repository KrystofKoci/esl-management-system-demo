"""
Adapter pro produkční Bluetooth SIG ESL (standardizovaný ESL Service / ESL Profile),
viz spec bod 30. Funkční kostra připravená na napojení na skutečný gateway/BLE
stack přes `GatewayClient` (viz `app/adapters/esl/gateway.py`) — bez fyzického
hardware nelze operace reálně provést, ale rozhraní je hotové.

Neimplementuje žádný proprietární protokol — pouze koncepty standardního
ESL GATT Service / ESL Profile (ESLP/ESLS) dle Bluetooth SIG.
"""
from typing import Any

from app.adapters.esl.base import ESLAdapter, DeviceStatusResult, OperationResult


class BluetoothSigESLAdapter(ESLAdapter):
    adapter_type = "bluetooth_sig"

    def __init__(self, gateway_client=None):
        # gateway_client = implementace `GatewayClient`, injektovaná zvenčí,
        # nikdy hardcoded. Bez ní adapter pouze vyhazuje NotImplementedError.
        self.gateway_client = gateway_client

    def _require_gateway(self):
        if not self.gateway_client:
            raise NotImplementedError(
                "BluetoothSigESLAdapter vyžaduje připojený gateway_client (viz "
                "app/adapters/esl/gateway.py::GatewayClient). Bez fyzického "
                "hardware/gateway nelze provést reálnou operaci."
            )

    def connect(self, hardware_id: str, metadata: dict) -> OperationResult:
        self._require_gateway()
        return self.gateway_client.register_device(hardware_id, metadata)

    def disconnect(self, hardware_id: str) -> OperationResult:
        self._require_gateway()
        return OperationResult(success=False, error_code="NOT_IMPLEMENTED", message="Odpojení zatím není definováno v GatewayClient")

    def get_status(self, hardware_id: str) -> DeviceStatusResult:
        self._require_gateway()
        return self.gateway_client.get_device_status(hardware_id)

    def update_display(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG") -> OperationResult:
        self._require_gateway()
        return self.gateway_client.send_image(hardware_id, image_bytes, image_format)

    def refresh_status(self, hardware_id: str) -> DeviceStatusResult:
        self._require_gateway()
        # synchronize_device u GatewayClient má vynutit čerstvý readback ze zařízení
        self.gateway_client.synchronize_device(hardware_id)
        return self.gateway_client.get_device_status(hardware_id)

    def identify(self, hardware_id: str) -> OperationResult:
        self._require_gateway()
        return self.gateway_client.identify_device(hardware_id)

    def get_capabilities(self, hardware_id: str) -> dict[str, Any]:
        self._require_gateway()
        status = self.gateway_client.get_device_status(hardware_id)
        return (status.raw or {}).get("capabilities", {})
