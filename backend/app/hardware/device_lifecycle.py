"""
8A-2B-6: lifecycle ESL zařízení (`esl_devices.lifecycle_status`) — administrativní stav zařízení vůči
hardware/providerovi. NENÍ to dosažitelnost (`status`) ani synchronizace obsahu (`display_sync_state`).

    REGISTERED           záznam existuje, provisioning ještě nebyl vyžádán
    PROVISIONING         existuje trvalá PROVISION operace, provider na zařízení pracuje
    ACTIVE               zařízení je v provozu — JEDINÝ stav, ve kterém dostává běžné SET_DISPLAY
    PROVISIONING_FAILED  provisioning definitivně selhal; záznam i historie operací zůstávají
    SUSPENDED            dočasně mimo provoz: žádné nové běžné aktualizace obsahu
    DEPROVISIONING       existuje trvalá DEPROVISION operace
    RETIRED              konečný stav: žádné hardware operace, záznam a historie zůstávají

Přechody dělá výhradně app/services/device_lifecycle_service.py podle výsledku trvalé operace.
"""
import enum


class DeviceLifecycle(str, enum.Enum):
    REGISTERED = "REGISTERED"
    PROVISIONING = "PROVISIONING"
    ACTIVE = "ACTIVE"
    PROVISIONING_FAILED = "PROVISIONING_FAILED"
    SUSPENDED = "SUSPENDED"
    DEPROVISIONING = "DEPROVISIONING"
    RETIRED = "RETIRED"


DEVICE_LIFECYCLE_STATES = tuple(state.value for state in DeviceLifecycle)
