"""
MinewAdapter — MÍSTO PŘIPRAVENÉ, ALE ZÁMĚRNĚ NEIMPLEMENTOVANÉ.

Neexistuje žádná veřejně ověřená dokumentace GATT služeb / charakteristik
ani REST/gateway API pro konkrétní model (např. Minew MZ5021), kterou by bylo
možné použít bez rizika, že si protokol "vymyslíme". Vytvářet BLE komunikaci
na základě odhadu je nebezpečné — může poškodit zařízení, nikdy nebude
spolehlivé a při dodání oficiální dokumentace od výrobce by se stejně
zahazovalo.

CO JE POTŘEBA OD VÝROBCE, ABY ŠLO TUTO TŘÍDU DOPLNIT (viz také
DEVELOPMENT/ESL-HARDWARE.md):
  - přesný model a revize hardware
  - BLE verze a podporovaný profil (proprietární vs. Bluetooth SIG ESLP/ESLS)
  - GATT service/characteristic UUID mapa NEBO REST/gateway API dokumentace
  - formát obrazových dat, které zařízení akceptuje (rozlišení, barevná hloubka,
    komprese/enkódování)
  - autentizační/párovací mechanismus
  - telemetrie (baterie, RSSI, last_seen) — jak a jak často se získává
  - OTA update mechanismus (pokud podporován)

Do té doby tato třída existuje pouze jako registrovatelné místo v `registry.py`
(NENÍ registrována defaultně) a při pokusu o použití vyhazuje explicitní chybu,
aby bylo okamžitě jasné, že chybí protokol, ne že je adapter tiše nefunkční.
"""
from typing import Any

from app.adapters.esl.base import ESLAdapter, DeviceStatusResult, OperationResult
from app.adapters.esl.encoders import MinewEncoder


class MinewAdapter(ESLAdapter):
    adapter_type = "minew"

    _NOT_READY_MSG = (
        "MinewAdapter není implementován — chybí oficiálně potvrzená dokumentace "
        "protokolu (GATT/REST) od výrobce. Viz DEVELOPMENT/ESL-HARDWARE.md pro "
        "seznam podkladů, které je třeba získat před implementací."
    )

    def wire_encoder(self) -> MinewEncoder:
        """8A-2B-10: STUB encoder — `encode` vrací NOT_SUPPORTED (wire formát není z dokumentace znám)."""
        return MinewEncoder()

    def connect(self, hardware_id: str, metadata: dict) -> OperationResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def disconnect(self, hardware_id: str) -> OperationResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def get_status(self, hardware_id: str) -> DeviceStatusResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def update_display(self, hardware_id: str, image_bytes: bytes, image_format: str = "PNG") -> OperationResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def refresh_status(self, hardware_id: str) -> DeviceStatusResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def identify(self, hardware_id: str) -> OperationResult:
        raise NotImplementedError(self._NOT_READY_MSG)

    def get_capabilities(self, hardware_id: str) -> dict[str, Any]:
        raise NotImplementedError(self._NOT_READY_MSG)
