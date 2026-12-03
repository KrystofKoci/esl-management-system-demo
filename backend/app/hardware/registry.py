"""
8A-2B-2: registry adaptérů — JEDINÉ místo, kde se klíč adaptéru (dnes `ESLDevice.adapter_type`,
od 2B-3 `ESLProviderConnection.adapter_key`) mapuje na konkrétní implementaci.

Adaptéry jsou reviewovaný kód vyjmenovaný TADY: žádné načítání z DB, žádné importy podle řetězce
za běhu. Registrují se jen skutečně funkční implementace — pro budoucí výrobce tu žádné atrapy nejsou.
Instance jsou singletony sdílené v rámci procesu, proto nesmí držet stav volání (viz contracts.py).

V1 fasáda `app/adapters/esl/registry.py` je jen pohled na tutéž tabulku.
"""
from app.adapters.esl.simulator import SimulatorAdapter
from app.hardware.contracts import ESLAdapterV2


class UnknownAdapterError(ValueError):
    """Klíč adaptéru není registrovaný, nebo registrovaná implementace nesplňuje kontrakt v2."""


_ADAPTERS: dict[str, object] = {
    "simulator": SimulatorAdapter(),
}


def get_registered_adapter(adapter_key: str) -> object:
    adapter = _ADAPTERS.get(adapter_key)
    if not adapter:
        raise UnknownAdapterError(f"Neznámý nebo nenakonfigurovaný ESL adapter_type: '{adapter_key}'")
    return adapter


def get_adapter_v2(adapter_key: str) -> ESLAdapterV2:
    adapter = get_registered_adapter(adapter_key)
    if not isinstance(adapter, ESLAdapterV2):
        raise UnknownAdapterError(f"ESL adaptér '{adapter_key}' neimplementuje Adapter Contract v2")
    return adapter


def register_adapter(adapter_key: str, adapter: object) -> None:
    _ADAPTERS[adapter_key] = adapter
