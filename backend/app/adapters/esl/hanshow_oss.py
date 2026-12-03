"""
Experimentální adapter pro open-source/Hanshow-styl ESL (spec bod 31).
URČENO POUZE PRO PROTOTYPOVÁNÍ A TESTOVÁNÍ. Nesmí být závislostí core systému —
registruje se pouze volitelně (viz registry.py), chybějící hardware/knihovny
nikdy nesmí způsobit pád zbytku aplikace.
"""
from typing import Any

from app.adapters.esl.base import ESLAdapter, DeviceStatusResult, OperationResult


class HanshowOpenSourceAdapter(ESLAdapter):
    adapter_type = "hanshow_oss"

    def __init__(self, gateway_client=None):
        self.gateway_client = gateway_client

    def _require_gateway(self):
        if not self.gateway_client:
            raise NotImplementedError(
                "HanshowOpenSourceAdapter je experimentální a vyžaduje gateway_client. "
                "Nepoužívat v produkci bez ověřeného hardware."
            )

    def connect(self, hardware_id: str, metadata: dict) -> OperationResult:
        self._require_gateway()
        return self.gateway_client.register_device(hardware_id, metadata)

    def disconnect(self, hardware_id: str) -> OperationResult:
        self._require_gateway()
        return OperationResult(success=False, error_code="NOT_IMPLEMENTED")

    def get_status(self, hardware_id: str) -> DeviceStatusResult:
        self._require_gateway()
        return self.gateway_client.get_device_status(hardware_id)

    def update_display(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG") -> OperationResult:
        self._require_gateway()
        return self.gateway_client.send_image(hardware_id, image_bytes, image_format)

    def refresh_status(self, hardware_id: str) -> DeviceStatusResult:
        self._require_gateway()
        self.gateway_client.synchronize_device(hardware_id)
        return self.gateway_client.get_device_status(hardware_id)

    def identify(self, hardware_id: str) -> OperationResult:
        self._require_gateway()
        return self.gateway_client.identify_device(hardware_id)

    def get_capabilities(self, hardware_id: str) -> dict[str, Any]:
        self._require_gateway()
        status = self.gateway_client.get_device_status(hardware_id)
        return (status.raw or {}).get("capabilities", {})

    def update_firmware(self, hardware_id: str, firmware_bytes: bytes) -> OperationResult:
        self._require_gateway()
        if hasattr(self.gateway_client, "update_firmware"):
            return self.gateway_client.update_firmware(hardware_id, firmware_bytes)
        return OperationResult(success=False, error_code="NOT_SUPPORTED")
