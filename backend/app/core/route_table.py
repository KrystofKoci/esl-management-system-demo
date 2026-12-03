"""
8A-2B-12A: tabulka všech API rout aplikace — pro inventuru (scripts/security_inventory.py) a pro testy, které musí
pokrýt KAŽDOU routu (tests/test_8a2b12a_oracle.py).

FastAPI od verze 0.14x drží routy vložené přes `include_router` jako líné skupiny (`app.routes` už není plochý seznam
`APIRoute`). Tady je jediné místo, které to rozbaluje; každý prvek výsledku má `path`, `methods`, `name`, `dependant`.
"""
from fastapi import FastAPI
from fastapi.routing import APIRoute


def api_routes(app: FastAPI) -> list:
    found = []
    for route in app.routes:
        if isinstance(route, APIRoute):
            found.append(route)
        elif hasattr(route, "effective_route_contexts"):
            found.extend(context for context in route.effective_route_contexts() if getattr(context, "methods", None))
    return found
