"""
8A-2B-11: ZDROJ CEN POKLADNY. Rozhraní `PosPriceSource` dává (prodejna, produkt, cena s DPH, platnost od)
k danému času; jeho výstup se ukládá do `pos_prices` a porovnání (pos_comparison_service) čte už jen tabulku.

Implementace (zdroj se konfiguruje NA TENANT — tabulka `pos_price_sources`, nejvýš jeden na tenant):

    CSV         ceny nahrává správce souborem (API `POST /api/pos/prices/import`). Formát: UTF-8 (BOM se
                toleruje), oddělovač `;` nebo `,`, první řádek je hlavička se sloupci
                    store_external_id   kód prodejny (stores.external_id)
                    ean                 kód produktu (products.ean); neznámý EAN se uloží bez produktu
                    price               prodejní cena VČETNĚ DPH, desetinná tečka nebo čárka
                    valid_from          začátek platnosti, ISO 8601 s časovou zónou (prázdné = okamžik importu)
                    unit_price, reference_price_30d   VOLITELNÉ (8A-2B-11B): jednotková cena a nejnižší cena za
                                        30 dní podle pokladny; porovnávají se s cenovkou jen informačně
                `sync()` nedělá nic — data přicházejí importem.
    SIMULATED   simulovaná pokladna pro demo a testy (jen development / test / e2e). Deterministická: cena
                pokladny = naše cena pro (prodejna, produkt) + ZÁMĚRNÉ rozdíly z konfigurace zdroje:
                    {"differences": [{"store": "<external_id>", "ean": "...", "kind": "PRICE", "price": "31.90"},
                                     {"store": "...", "ean": "...", "kind": "ROUNDING"},
                                     {"store": "...", "ean": "...", "kind": "MISSING"},
                                     {"store": "...", "ean": "...", "kind": "EXTRA", "price": "49.90"}]}
                PRICE = pokladna má jinou cenu, ROUNDING = naši cenu zaokrouhlenou na celé koruny, MISSING =
                pokladna produkt nemá (platí pro dvojici, kterou pokladna ještě nikdy neměla), EXTRA = pokladna
                má produkt, který u nás v prodejně na cenovce není. `sync()` je množinový: pevný počet příkazů
                bez ohledu na počet prodejen a produktů.

Napojení na skutečnou pokladnu (Demo Retail, 8A-3) = další implementace téhož rozhraní; žádná logika konkrétního
zákazníka tu není. Řádek `pos_prices` se nepřepisuje: nová cena = nový řádek s novějším `valid_from`.
"""
import csv
import io
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import BinaryIO, Protocol

from sqlalchemy import DateTime, bindparam, select, text
from sqlalchemy.dialects.postgresql import ARRAY, NUMERIC, TEXT
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.pos import PosPrice, PosPriceImport, PosPriceSource as PosPriceSourceRow
from app.models.product import Product
from app.models.store import Store
from app.services.simulator_access import simulator_controls_enabled

KIND_CSV, KIND_SIMULATED = "CSV", "SIMULATED"
CSV_COLUMNS = ("store_external_id", "ean", "price", "valid_from")
# 8A-2B-11B: volitelné sloupce — jednotková cena a nejnižší cena za 30 dní tak, jak je eviduje pokladna. Porovnávají
# se s cenovkou jen informačně (druhy rozdílu UNIT_PRICE / REFERENCE_PRICE), nic se nevynucuje.
OPTIONAL_PRICE_COLUMNS = ("unit_price", "reference_price_30d")
SIMULATED_DIFFERENCE_KINDS = ("PRICE", "ROUNDING", "MISSING", "EXTRA")
MAX_REPORTED_ERRORS = 50
_INSERT_CHUNK = 1000


class PosSourceError(Exception):
    """Zdroj nelze použít (neznámý druh, simulovaná pokladna mimo vývojové prostředí, vadná konfigurace)."""


class PosPriceSource(Protocol):
    kind: str

    def sync(self, db: Session, tenant_id: uuid.UUID, *, now: datetime) -> dict:
        """Dotáhne ceny pokladny platné k času `now` do `pos_prices`. Necommituje. Vrací počítadla."""


@dataclass
class CsvParseResult:
    rows: list = field(default_factory=list)      # (store_external_id, ean, Decimal, datetime | None)
    optional: list = field(default_factory=list)  # k řádkům: (unit_price | None, reference_price_30d | None)
    errors: list = field(default_factory=list)    # [{"line": n, "error": "..."}]
    total: int = 0
    rejected: int = 0


def _reject(result: CsvParseResult, line: int, error: str) -> None:
    result.rejected += 1
    if len(result.errors) < MAX_REPORTED_ERRORS:
        result.errors.append({"line": line, "error": error})


def _csv_records(stream: BinaryIO):
    """8A-SCALE-2F: řádky CSV ze SOUBOROVÉHO proudu (ne celého souboru v paměti) -> (číslo řádku, {sloupec: hodnota}).
    Hlavička (oddělovač, povinné sloupce) se ověří před prvním řádkem."""
    text_stream = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
    try:
        header = text_stream.readline()
        delimiter = ";" if header.count(";") >= header.count(",") else ","
        columns = [(name or "").strip().lower() for name in next(csv.reader([header], delimiter=delimiter), [])]
        missing = [name for name in CSV_COLUMNS[:3] if name not in columns]
        if missing:
            raise PosSourceError(f"V hlavičce chybí sloupce: {', '.join(missing)} (očekává se {';'.join(CSV_COLUMNS)})")
        reader = csv.reader(text_stream, delimiter=delimiter)
        for values in reader:
            yield reader.line_num + 1, {name: (value or "").strip() for name, value in zip(columns, values)}
    except UnicodeDecodeError:
        raise PosSourceError("Soubor není v kódování UTF-8") from None
    finally:
        text_stream.detach()


def _parse_record(result: CsvParseResult, line: int, row: dict) -> tuple | None:
    """Jeden řádek -> (číslo řádku, store, ean, cena, valid_from, (unit_price, reference_price_30d)); vadný se odmítne
    (None)."""
    if not any(row.values()):
        return None
    result.total += 1
    store, ean = row.get("store_external_id", ""), row.get("ean", "")
    if not store or not ean or len(ean) > 100:
        _reject(result, line, "chybí store_external_id nebo ean")
        return None
    try:
        price = Decimal(row.get("price", "").replace(" ", "").replace(",", "."))
    except InvalidOperation:
        _reject(result, line, "neplatná cena")
        return None
    if not price.is_finite() or price < 0 or price >= Decimal("10000000000"):
        _reject(result, line, "cena mimo rozsah")
        return None
    valid_from = None
    if row.get("valid_from"):
        try:
            valid_from = datetime.fromisoformat(row["valid_from"].replace("Z", "+00:00"))
        except ValueError:
            _reject(result, line, "valid_from není ISO 8601")
            return None
        if valid_from.tzinfo is None:
            _reject(result, line, "valid_from musí mít časovou zónu")
            return None
    # 8A-2B-11B: volitelné sloupce unit_price / reference_price_30d (prázdné nebo chybějící = zdroj je nedodal).
    optional = []
    for name in OPTIONAL_PRICE_COLUMNS:
        raw = row.get(name, "").replace(" ", "").replace(",", ".")
        try:
            value = Decimal(raw).quantize(Decimal("0.01")) if raw else None
        except InvalidOperation:
            value = Decimal("NaN")
        if value is not None and (not value.is_finite() or value < 0 or value >= Decimal("10000000000")):
            _reject(result, line, "neplatná jednotková nebo referenční cena")
            return None
        optional.append(value)
    return line, store, ean, price.quantize(Decimal("0.01")), valid_from, tuple(optional)


def iter_csv_batches(stream: BinaryIO, result: CsvParseResult, *, size: int):
    """8A-SCALE-2F: platné řádky po dávkách nejvýš `size` [(řádek, store, ean, cena, valid_from, volitelné)]; počítadla
    a chyby průběžně do `result`. Paměť je dána dávkou, ne velikostí souboru."""
    batch = []
    for line, row in _csv_records(stream):
        parsed = _parse_record(result, line, row)
        if parsed is None:
            continue
        batch.append(parsed)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def parse_csv(data: bytes) -> CsvParseResult:
    """Čistá funkce: bajty souboru -> řádky + chyby po řádcích. Vadný řádek se odmítne, ostatní projdou."""
    result = CsvParseResult()
    for batch in iter_csv_batches(io.BytesIO(data), result, size=_INSERT_CHUNK):
        for _line, store, ean, price, valid_from, optional in batch:
            result.rows.append((store, ean, price, valid_from))
            result.optional.append(optional)
    return result


# 8A-SCALE-2F: dávka importu JEDNÍM předem připraveným příkazem (pole místo řádků VALUES) — sestavení vícenásobného
# INSERT ... VALUES pro 1 000 řádků stálo SQLAlchemy víc času než samotný zápis. Stejná pravidla ON CONFLICT jako dřív:
# stejný klíč = oprava ceny, nezměněný řádek se nepřepisuje (RETURNING vrací jen vložené / změněné).
_UPSERT_BATCH = text("""
INSERT INTO pos_prices (tenant_id, store_id, product_id, product_code, price, valid_from, source, import_id, unit_price,
                        reference_price_30d)
SELECT :tenant, x.store_id, x.product_id, x.code, x.price, x.valid_from, :source, :import_id, x.unit_price, x.reference_price
FROM unnest(:stores, :products, :codes, :prices, :valid, :units, :refs)
     AS x(store_id, product_id, code, price, valid_from, unit_price, reference_price)
ON CONFLICT (tenant_id, store_id, product_code, valid_from) DO UPDATE SET
    price = EXCLUDED.price, product_id = EXCLUDED.product_id, source = EXCLUDED.source, import_id = EXCLUDED.import_id,
    unit_price = EXCLUDED.unit_price, reference_price_30d = EXCLUDED.reference_price_30d
WHERE pos_prices.price IS DISTINCT FROM EXCLUDED.price OR pos_prices.unit_price IS DISTINCT FROM EXCLUDED.unit_price
   OR pos_prices.reference_price_30d IS DISTINCT FROM EXCLUDED.reference_price_30d
RETURNING id
""").bindparams(
    bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))), bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))),
    bindparam("codes", type_=ARRAY(TEXT)), bindparam("prices", type_=ARRAY(NUMERIC(12, 2))),
    bindparam("valid", type_=ARRAY(DateTime(timezone=True))), bindparam("units", type_=ARRAY(NUMERIC(12, 2))),
    bindparam("refs", type_=ARRAY(NUMERIC(12, 2))),
)


def import_limit(db: Session, tenant_id: uuid.UUID) -> int:
    """8A-SCALE-2F (ADR 8A-SCALE-2F/6): limit velikosti importu tenantu v bajtech — `max_import_bytes` z konfigurace
    zdroje (nastavuje správce, nejvýš POS_IMPORT_MAX_BYTES_CEILING), jinak bezpečný výchozí POS_IMPORT_MAX_BYTES."""
    row = source_of(db, tenant_id)
    configured = (row.config or {}).get("max_import_bytes") if row is not None else None
    if isinstance(configured, int) and not isinstance(configured, bool) and configured > 0:
        return min(configured, settings.POS_IMPORT_MAX_BYTES_CEILING)
    return settings.POS_IMPORT_MAX_BYTES


def too_large_message(limit: int) -> str:
    mb = lambda value: f"{value / 1_000_000:.0f} MB"  # noqa: E731
    return (f"Soubor je příliš velký: limit importu tenantu je {mb(limit)} (správce ho může zvýšit v konfiguraci "
            f"zdroje cen pokladny, `max_import_bytes`, nejvýš {mb(settings.POS_IMPORT_MAX_BYTES_CEILING)})")


def import_csv(db: Session, tenant_id: uuid.UUID, data: "bytes | BinaryIO", *, requested_by: uuid.UUID | None = None,
               now: datetime | None = None) -> dict:
    """
    Import cen pokladny z CSV (viz hlavička modulu). `data` = bajty nebo binární soubor (API předává dočasný soubor).
    8A-SCALE-2F: zpracování PO DÁVKÁCH _INSERT_CHUNK řádků se stálou pamětí — soubor se čte proudem, produkty se
    dohledají pro EAN dávky, dávka se vloží s ON CONFLICT (stejný klíč prodejna + EAN + valid_from = oprava ceny; dva
    řádky téhož klíče v souboru: platí poslední). Prodejny tenantu se načtou jednou. Řádek s neznámou prodejnou se
    odmítne; neznámý EAN se uloží bez produktu (porovnání ho vykáže jako „jen v pokladně“). Celý import je jedna
    transakce (soubor se uloží celý, nebo vůbec). Commituje. Vrací souhrn importu.
    """
    now = now or datetime.now(timezone.utc)
    if isinstance(data, (bytes, bytearray)):
        limit = import_limit(db, tenant_id)
        if len(data) > limit:
            raise PosSourceError(too_large_message(limit))
        data = io.BytesIO(data)
    parsed = CsvParseResult()
    stores = {external_id: store_id for store_id, external_id in db.execute(
        select(Store.id, Store.external_id).where(Store.tenant_id == tenant_id, Store.external_id.isnot(None)))}
    import_id = uuid.uuid4()
    inserted = written = 0
    try:
        for batch in iter_csv_batches(data, parsed, size=_INSERT_CHUNK):
            eans = sorted({row[2] for row in batch})
            products = {ean: product_id for product_id, ean in db.execute(
                select(Product.id, Product.ean).where(Product.tenant_id == tenant_id, Product.ean.in_(eans)))}
            values: dict = {}
            for line, store, ean, price, valid_from, (unit_price, reference_price) in batch:
                store_id = stores.get(store)
                if store_id is None:
                    _reject(parsed, line, f"neznámá prodejna {store[:40]!r}")
                    continue
                key = (store_id, ean, valid_from or now)
                values.pop(key, None)          # dva řádky téhož klíče: platí poslední (pořadí zachová dict)
                values[key] = (store_id, products.get(ean), ean, price, valid_from or now, unit_price, reference_price)
            if not values:
                continue
            rows = list(values.values())
            inserted += len(db.execute(_UPSERT_BATCH, {
                "tenant": tenant_id, "source": KIND_CSV, "import_id": import_id,
                **{name: [row[index] for row in rows]
                   for index, name in enumerate(("stores", "products", "codes", "prices", "valid", "units", "refs"))},
            }).all())
            written += len(values)
    except PosSourceError:
        db.rollback()
        raise
    summary = {"import_id": str(import_id), "rows_total": parsed.total, "rows_inserted": inserted,
               "rows_unchanged": written - inserted, "rows_rejected": parsed.rejected, "errors": parsed.errors}
    db.add(PosPriceImport(
        id=import_id, tenant_id=tenant_id, source=KIND_CSV, requested_by=requested_by, rows_total=parsed.total,
        rows_inserted=inserted, rows_unchanged=written - inserted, rows_rejected=parsed.rejected, errors=parsed.errors,
    ))
    db.commit()
    return summary


class CsvPosPriceSource:
    kind = KIND_CSV

    def sync(self, db: Session, tenant_id: uuid.UUID, *, now: datetime) -> dict:
        return {"inserted": 0}       # ceny přicházejí importem souboru


_UUIDS = ARRAY(PG_UUID(as_uuid=True))
# Naše cena pro (prodejna, produkt) = desired cena cenovek s tím produktem v prodejně (výsledek kanonického
# pricing resolveru při poslední přípravě obsahu). Více cenovek téhož produktu: platí naposledy změněná.
OUR_PRICES = """
    SELECT d.store_id, d.assigned_product_id AS product_id, p.ean AS code,
           (array_agg(CAST(round(CAST(d.desired_price AS numeric), 2) AS numeric(12, 2))
                      ORDER BY d.desired_changed_at DESC NULLS LAST, d.id))[1] AS price,
           max(d.desired_changed_at) AS changed_at
    FROM esl_devices d
    JOIN stores s ON s.id = d.store_id AND s.tenant_id = d.tenant_id AND s.dispatch_mode IN ({modes})
    JOIN products p ON p.id = d.assigned_product_id AND p.tenant_id = d.tenant_id
    WHERE d.tenant_id = :tenant AND d.desired_price IS NOT NULL AND d.lifecycle_status = 'ACTIVE'
      AND COALESCE(p.ean, '') <> ''
    GROUP BY d.store_id, d.assigned_product_id, p.ean
"""
_LATEST_PRICE = ("(SELECT pp.price FROM pos_prices pp WHERE pp.tenant_id = :tenant AND pp.store_id = src.store_id "
                 "AND pp.product_code = src.code AND pp.valid_from <= :now ORDER BY pp.valid_from DESC LIMIT 1)")
_SIMULATED_SYNC = text(f"""
WITH ours AS ({OUR_PRICES.format(modes="'LIVE', 'SHADOW'")}),
injected AS (
    SELECT * FROM unnest(:d_stores, :d_codes, :d_kinds, :d_prices) AS x(store_id, code, kind, price)
),
src AS (
    SELECT o.store_id, o.product_id, o.code,
           CASE i.kind WHEN 'PRICE' THEN i.price
                       WHEN 'ROUNDING' THEN CAST(round(o.price / :unit) * :unit AS numeric(12, 2))
                       ELSE o.price END AS price
    FROM ours o LEFT JOIN injected i ON i.store_id = o.store_id AND i.code = o.code AND i.kind <> 'EXTRA'
    WHERE i.kind IS DISTINCT FROM 'MISSING'
    UNION ALL
    SELECT i.store_id, (SELECT p.id FROM products p WHERE p.tenant_id = :tenant AND p.ean = i.code LIMIT 1), i.code, i.price
    FROM injected i JOIN stores s ON s.id = i.store_id AND s.tenant_id = :tenant AND s.dispatch_mode IN ('LIVE', 'SHADOW')
    WHERE i.kind = 'EXTRA'
)
INSERT INTO pos_prices (tenant_id, store_id, product_id, product_code, price, valid_from, source)
SELECT :tenant, src.store_id, src.product_id, src.code, src.price, :now, 'SIMULATED'
FROM src
WHERE src.price IS NOT NULL AND {_LATEST_PRICE} IS DISTINCT FROM src.price
ON CONFLICT (tenant_id, store_id, product_code, valid_from) DO NOTHING
""").bindparams(
    bindparam("d_stores", type_=_UUIDS), bindparam("d_codes", type_=ARRAY(TEXT)), bindparam("d_kinds", type_=ARRAY(TEXT)),
    bindparam("d_prices", type_=ARRAY(NUMERIC(12, 2))),
)


class SimulatedPosPriceSource:
    """Simulovaná pokladna (viz hlavička modulu). `sync` = dva příkazy: prodejny rozdílů + jeden INSERT ... SELECT."""
    kind = KIND_SIMULATED

    def __init__(self, config: dict | None = None):
        self.config = config or {}

    def differences(self, db: Session, tenant_id: uuid.UUID) -> list[tuple]:
        """Záměrné rozdíly z konfigurace jako (store_id, ean, kind, cena | None). Neznámá prodejna se přeskočí."""
        configured = [d for d in self.config.get("differences", []) if isinstance(d, dict)]
        if not configured:
            return []
        stores = {external_id: store_id for store_id, external_id in db.execute(
            select(Store.id, Store.external_id).where(Store.tenant_id == tenant_id, Store.external_id.isnot(None)))}
        rows = []
        for item in configured:
            kind, store_id, ean = str(item.get("kind", "")).upper(), stores.get(item.get("store")), str(item.get("ean") or "")
            if kind not in SIMULATED_DIFFERENCE_KINDS or store_id is None or not ean:
                continue
            price = None
            if kind in ("PRICE", "EXTRA"):
                try:
                    price = Decimal(str(item.get("price"))).quantize(Decimal("0.01"))
                except (InvalidOperation, TypeError):
                    continue
            rows.append((store_id, ean, kind, price))
        return rows

    def sync(self, db: Session, tenant_id: uuid.UUID, *, now: datetime) -> dict:
        rows = self.differences(db, tenant_id)
        inserted = db.execute(_SIMULATED_SYNC, {
            "tenant": tenant_id, "now": now, "unit": Decimal(str(settings.POS_ROUNDING_UNIT)),
            "d_stores": [row[0] for row in rows], "d_codes": [row[1] for row in rows],
            "d_kinds": [row[2] for row in rows], "d_prices": [row[3] for row in rows],
        }).rowcount
        return {"inserted": inserted, "differences_configured": len(rows)}


def simulated_allowed() -> bool:
    """Simulovaná pokladna je vývojový nástroj — stejná politika prostředí jako ovládání simulátoru ESL."""
    return simulator_controls_enabled()


def build_source(kind: str, config: dict | None = None) -> PosPriceSource:
    if kind == KIND_CSV:
        return CsvPosPriceSource()
    if kind == KIND_SIMULATED:
        if not simulated_allowed():
            raise PosSourceError("Simulovaná pokladna je dostupná jen ve vývojovém prostředí")
        return SimulatedPosPriceSource(config)
    raise PosSourceError(f"Neznámý zdroj cen pokladny: {kind!r}")


def source_of(db: Session, tenant_id: uuid.UUID) -> PosPriceSourceRow | None:
    return db.execute(select(PosPriceSourceRow).where(PosPriceSourceRow.tenant_id == tenant_id)).scalar_one_or_none()


def configure_source(db: Session, tenant_id: uuid.UUID, kind: str, config: dict | None, *, is_active: bool = True) -> PosPriceSourceRow:
    """Nastaví zdroj tenantu (upsert jednoho řádku). Validuje druh a tvar konfigurace. Commituje."""
    config = dict(config or {})
    build_source(kind, config)                    # neznámý druh / zakázané prostředí -> PosSourceError
    differences = config.get("differences", [])
    if not isinstance(differences, list) or len(differences) > 1000:
        raise PosSourceError("Konfigurace: `differences` musí být seznam (nejvýš 1000 položek)")
    for item in differences:
        if not isinstance(item, dict) or str(item.get("kind", "")).upper() not in SIMULATED_DIFFERENCE_KINDS:
            raise PosSourceError(f"Konfigurace: neplatný rozdíl (kind musí být jeden z {', '.join(SIMULATED_DIFFERENCE_KINDS)})")
    # 8A-SCALE-2F: limit velikosti importu tenantu (bajty) — celé číslo od 1 MB do stropu nasazení.
    if "max_import_bytes" in config:
        limit = config["max_import_bytes"]
        ceiling = settings.POS_IMPORT_MAX_BYTES_CEILING
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1_000_000 <= limit <= ceiling:
            raise PosSourceError(f"Konfigurace: `max_import_bytes` musí být celé číslo od 1000000 do {ceiling}")
    row = source_of(db, tenant_id)
    if row is None:
        row = PosPriceSourceRow(tenant_id=tenant_id, kind=kind, config=config, is_active=is_active)
        db.add(row)
    else:
        row.kind, row.config, row.is_active = kind, config, is_active
    db.commit()
    return row
