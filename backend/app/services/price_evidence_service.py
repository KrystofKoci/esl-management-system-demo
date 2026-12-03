"""
8A-2B-11: DŮKAZ „kdy cenovka ukazovala jakou cenu“ — čtení, export a retence `shelf_price_history`.

Řádky zapisuje databázový trigger při každé změně potvrzeného obsahu zařízení (viz app/models/shelf_price.py);
tady se jen čtou. Jeden řádek = „od `confirmed_at` cenovka prokazatelně ukazovala tento obsah“; platil do dalšího
řádku téhož zařízení (`shown_until`). U posledního řádku zařízení je `shown_until` prázdné a export k němu uvádí
čas posledního readbacku, který tentýž obsah znovu doložil (`last_readback_at`).

RETENCE (SHELF_PRICE_HISTORY_RETENTION_DAYS, výchozí 3 roky — cenová evidence, zákon o cenách §11): maže se jen
řádek starší než mez, ke kterému existuje NOVĚJŠÍ řádek téhož zařízení — poslední známý stav cenovky se nemaže nikdy.
"""
import csv
import io
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.config import settings

CSV_HEADER = ("prodejna", "cenovka", "ean", "produkt", "zobrazena_cena", "mena", "zobrazeno_od", "zobrazeno_do",
              "posledni_readback", "uroven_potvrzeni", "content_hash", "otisk_obsahu", "zdroj_ceny", "puvod_zaznamu")

# Interval řádku = <confirmed_at, další řádek téhož zařízení). Okno se počítá nad celou historií zařízení prodejny,
# teprve potom se filtruje obdobím — řádek, který začal před obdobím a platil v něm, do exportu patří.
_EXPORT = text("""
SELECT h.id, h.device_id, h.product_id, h.displayed_price, h.currency, h.confirmed_at, h.shown_until, h.content_hash,
       h.content_fingerprint, h.confirmation_level, h.price_source, h.origin,
       d.hardware_id, CASE WHEN h.shown_until IS NULL THEN d.confirmed_at END AS last_readback_at,
       p.ean, p.name AS product_name
FROM (
    SELECT s.*, lead(s.confirmed_at) OVER (PARTITION BY s.device_id ORDER BY s.confirmed_at, s.recorded_at, s.id) AS shown_until
    FROM shelf_price_history s
    WHERE s.tenant_id = :tenant AND s.store_id = :store
) h
LEFT JOIN esl_devices d ON d.id = h.device_id AND d.tenant_id = :tenant
LEFT JOIN products p ON p.id = h.product_id AND p.tenant_id = :tenant
WHERE h.confirmed_at < :until AND (h.shown_until IS NULL OR h.shown_until > :since)
  AND (CAST(:product AS uuid) IS NULL OR h.product_id = CAST(:product AS uuid))
ORDER BY d.hardware_id NULLS LAST, h.device_id, h.confirmed_at, h.id
LIMIT :limit
""")
_RETENTION = text("""
DELETE FROM shelf_price_history WHERE id IN (
    SELECT h.id FROM shelf_price_history h
    WHERE h.recorded_at < :cutoff
      AND EXISTS (SELECT 1 FROM shelf_price_history n WHERE n.device_id = h.device_id
                  AND (n.confirmed_at, n.recorded_at) > (h.confirmed_at, h.recorded_at))
    LIMIT :batch)
""")


def evidence_rows(db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID, *, since: datetime, until: datetime,
                  product_id: uuid.UUID | None = None, limit: int | None = None) -> list:
    """Záznamy prodejny, jejichž interval zasahuje do <since, until). Jeden dotaz; nejvýš `limit` řádků (+1 navíc
    by znamenalo oříznutí — volající to pozná podle délky)."""
    limit = limit or settings.PRICE_EVIDENCE_EXPORT_MAX_ROWS
    return db.execute(_EXPORT, {
        "tenant": tenant_id, "store": store_id, "since": since, "until": until,
        "product": str(product_id) if product_id else None, "limit": limit + 1,
    }).all()


def row_out(row) -> dict:
    stamp = lambda value: value.isoformat() if value else None  # noqa: E731
    return {
        "id": str(row.id), "device_id": str(row.device_id), "hardware_id": row.hardware_id,
        "product_id": str(row.product_id) if row.product_id else None, "ean": row.ean, "product_name": row.product_name,
        "displayed_price": float(row.displayed_price) if row.displayed_price is not None else None, "currency": row.currency,
        "confirmed_at": stamp(row.confirmed_at), "shown_until": stamp(row.shown_until),
        "last_readback_at": stamp(row.last_readback_at), "confirmation_level": row.confirmation_level,
        "content_hash": row.content_hash, "content_fingerprint": row.content_fingerprint,
        "price_source": row.price_source, "origin": row.origin,
    }


def to_csv(rows: list, store_label: str) -> str:
    """CSV (UTF-8 s BOM, oddělovač `;`, CRLF). Časy ISO 8601 s časovou zónou; cena s desetinnou tečkou."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=";", lineterminator="\r\n")
    writer.writerow(CSV_HEADER)
    stamp = lambda value: value.isoformat() if value else ""  # noqa: E731
    for row in rows:
        writer.writerow([
            store_label, row.hardware_id or str(row.device_id), row.ean or "", row.product_name or "",
            "" if row.displayed_price is None else f"{row.displayed_price:.2f}", row.currency or "",
            stamp(row.confirmed_at), stamp(row.shown_until), stamp(row.last_readback_at), row.confirmation_level,
            row.content_hash or "", row.content_fingerprint, row.price_source, row.origin,
        ])
    return chr(0xFEFF) + buffer.getvalue()      # BOM: Excel pak soubor otevře jako UTF-8


def apply_retention(db: Session, *, now: datetime | None = None, batch: int = 5000, max_batches: int = 20) -> dict:
    """Smaže záznamy starší než retence, ke kterým existuje novější záznam téhož zařízení. Po dávkách, commit na
    dávku; nejvýš `max_batches` dávek na běh (zbytek vezme další běh)."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=settings.SHELF_PRICE_HISTORY_RETENTION_DAYS)
    deleted = batches = 0
    for _ in range(max_batches):
        count = db.execute(_RETENTION, {"cutoff": cutoff, "batch": batch}).rowcount
        db.commit()
        deleted += count
        batches += 1
        if count < batch:
            break
    return {"deleted": deleted, "batches": batches, "cutoff": cutoff.isoformat(),
            "retention_days": settings.SHELF_PRICE_HISTORY_RETENTION_DAYS}
