"""
V1 fasáda registry ESL adaptérů — zachovaná pro stávající volající (simulator control, seedy, testy).

Tabulka adaptérů žije v `app/hardware/registry.py` (8A-2B-2); tady je jen pohled na TUTÉŽ tabulku,
takže `register_adapter` z obou míst vidí business tok i v1 volající stejně. Nový kód má používat
`app.hardware.registry.get_adapter_v2` / funkce z `app.hardware.compat`.
"""
from app.adapters.esl.base import ESLAdapter
from app.hardware.registry import _ADAPTERS, get_registered_adapter, register_adapter  # noqa: F401


def get_adapter(adapter_type: str) -> ESLAdapter:
    return get_registered_adapter(adapter_type)
