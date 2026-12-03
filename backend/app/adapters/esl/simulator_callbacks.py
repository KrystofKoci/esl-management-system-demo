"""
8A-2B-11: simulátor jako ODESÍLATEL callbacků do inboxu (`POST /api/inbox/{source}`) — vývojový nástroj.

Sestaví události ve vendor-neutrální obálce inboxu, podepíše je stejnou funkcí, jakou inbox ověřuje
(`inbox_service.sign`), a doručí je přes předaný `post` (HTTP klient v drillu, TestClient v testech, přímé volání
služby v simulator API). FAULT INJECTION:

    none            každá událost jednou, v pořadí
    duplicate       každá událost dvakrát (druhé doručení musí inbox poznat jako duplicitu)
    reorder         události v OPAČNÉM pořadí (starší dorazí po novější -> STALE)
    delay           požadavek nese časové razítko staré `delay_seconds` (uvnitř okna projde, mimo okno 401)
    bad_signature   podpis neodpovídá tělu (401, payload se neukládá)

Nic z toho není produkční API: modul nic neposílá sám od sebe a používá ho jen simulator router a drilly.
"""
import json
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from app.services.inbox_service import HEADER_SIGNATURE, HEADER_TIMESTAMP, sign

FAULTS = ("none", "duplicate", "reorder", "delay", "bad_signature")


@dataclass(frozen=True)
class Delivery:
    payload: dict
    bad_signature: bool = False
    age_seconds: float = 0.0        # o kolik je časové razítko požadavku starší než okamžik odeslání


def build_event(hardware_id: str, *, sequence: int, outcome: str = "CONFIRMED", confirmation_level: str = "DISPLAY_CONFIRMED",
                provider_operation_id: str | None = None, content_fingerprint: str | None = None,
                event_id: str | None = None, occurred_at: datetime | None = None) -> dict:
    """Jedna událost v obálce inboxu (jen netajná technická data — žádná cena ani obsah)."""
    event = {
        "event_id": event_id or f"sim-{uuid.uuid4().hex}", "type": "DISPLAY_RESULT", "hardware_id": hardware_id,
        "sequence": sequence, "occurred_at": (occurred_at or datetime.now(timezone.utc)).isoformat(),
        "outcome": outcome, "confirmation_level": confirmation_level,
    }
    if provider_operation_id:
        event["provider_operation_id"] = provider_operation_id
    if content_fingerprint:
        event["content_fingerprint"] = content_fingerprint
    return event


def plan(events: list[dict], fault: str = "none", *, delay_seconds: float = 0.0) -> list[Delivery]:
    """Čistá funkce: které požadavky a v jakém pořadí odeslat pro danou poruchu."""
    if fault not in FAULTS:
        raise ValueError(f"Neznámá porucha callbacku: {fault!r}")
    if fault == "duplicate":
        return [Delivery(event) for event in events for _ in range(2)]
    if fault == "reorder":
        return [Delivery(event) for event in reversed(events)]
    if fault == "delay":
        return [Delivery(event, age_seconds=delay_seconds) for event in events]
    if fault == "bad_signature":
        return [Delivery(event, bad_signature=True) for event in events]
    return [Delivery(event) for event in events]


def signed_request(secret: str, delivery: Delivery, *, now: float | None = None) -> tuple[dict, bytes]:
    """(hlavičky, tělo) jednoho požadavku. `bad_signature` podepíše JINÉ tělo, než které se odešle."""
    body = json.dumps(delivery.payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    timestamp = int((now if now is not None else time.time()) - delivery.age_seconds)
    signature = sign(secret, timestamp, body + b"tampered" if delivery.bad_signature else body)
    return {HEADER_TIMESTAMP: str(timestamp), HEADER_SIGNATURE: signature, "content-type": "application/json"}, body


def deliver(post: Callable[[dict, bytes], tuple[int, dict]], secret: str, deliveries: list[Delivery], *,
            now: float | None = None) -> list[dict]:
    """Odešle požadavky přes `post(hlavičky, tělo) -> (HTTP stav, JSON odpovědi)`. Vrací výsledek každého doručení."""
    results = []
    for delivery in deliveries:
        headers, body = signed_request(secret, delivery, now=now)
        status_code, response = post(headers, body)
        results.append({"event_id": delivery.payload["event_id"], "sequence": delivery.payload.get("sequence"),
                        "http_status": status_code, "status": (response or {}).get("status"),
                        "bad_signature": delivery.bad_signature, "age_seconds": delivery.age_seconds})
    return results
