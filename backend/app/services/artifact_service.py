"""
8A-2B-10: úložiště a cache výstupů render pipeline (`rendered_artifacts`).

    ensure_rendered(db, tenant, RenderInput, encoder)
        1) paměť procesu (TTL)             -> zásah: žádné SQL, žádný render
        2) lookup podle render_key (1 SQL) -> zásah: žádný render
        3) render MIMO transakci           -> INSERT ... ON CONFLICT (1 SQL) -> commit

Render nikdy neběží v otevřené DB transakci ani pod zámkem zařízení: `ensure_rendered` vyžaduje session
bez rozdělané práce a před renderem ukončí i svou čtecí transakci. Dva workery se stejným vstupem
vyrobí stejné bajty; unikátní index + ON CONFLICT z nich udělá jeden řádek.

Deduplikace i lookup jsou vždy uvnitř tenantu (každý dotaz nese tenant_id).

GC (`collect_garbage`): bounded dávky, maže artefakty, na které se nikdo neodkázal déle než grace
(default 7 dní) a jejichž render_key nechrání žádná operace: ne-terminální, poslední SET_DISPLAY operace
zařízení, ani operace nesoucí desired / potvrzený obsah zařízení.
"""
from __future__ import annotations

import hashlib
import logging
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware.contracts import EncodedPayload
from app.hardware.encoding import EncoderNotSupported, WireEncoder
from app.hardware.operations import TERMINAL_STATUSES
from app.models.rendered_artifact import RenderedArtifact
from app.render.model import RenderError, RenderInput, RenderProfile, render_key as compute_render_key
from app.render.panel import to_panel
from app.render.pipeline import KIND_CANONICAL, KIND_WIRE, Rendered, RenderedSet, render_artifacts

logger = logging.getLogger(__name__)

CACHE_TTL_SECONDS = 300.0
CACHE_MAX_ENTRIES = 512
# `last_referenced_at` se při zásahu posouvá nejvýš jednou za tuto dobu (ne při každém čtení).
TOUCH_INTERVAL = timedelta(hours=1)
MIN_GRACE_DAYS = 1.0


# --- ArtifactStore: kde leží bajty --------------------------------------------------------------------

class ArtifactUnavailable(Exception):
    """Bajty artefaktu nejdou získat (chybí řádek, data nebo store pro dané schéma)."""


class ArtifactStore(ABC):
    """Úložiště bajtů artefaktu. Metadata jsou vždy v `rendered_artifacts`; store řeší jen `data`."""
    scheme: str

    @abstractmethod
    def put(self, artifact_id: uuid.UUID, data: bytes) -> tuple[str, bytes | None]:
        """Uloží bajty. Vrací (storage_uri, bajty pro sloupec `data` nebo None, leží-li jinde)."""

    @abstractmethod
    def get(self, storage_uri: str, inline: bytes | None) -> bytes:
        """Vrátí bajty artefaktu (`inline` = obsah sloupce `data`)."""


class DbArtifactStore(ArtifactStore):
    """Bajty přímo v PostgreSQL (`rendered_artifacts.data`), storage_uri "db:<id>"."""
    scheme = "db"

    def put(self, artifact_id: uuid.UUID, data: bytes) -> tuple[str, bytes | None]:
        return f"db:{artifact_id}", data

    def get(self, storage_uri: str, inline: bytes | None) -> bytes:
        if inline is None:
            raise ArtifactUnavailable("Artefakt nemá uložená data")
        return bytes(inline)


_STORES: dict[str, ArtifactStore] = {"db": DbArtifactStore()}
_DEFAULT_SCHEME = "db"


def register_store(store: ArtifactStore) -> None:
    """Bod rozšíření pro object storage (S3 apod.): nový store se registruje pod svým schématem."""
    _STORES[store.scheme] = store


def read_bytes(storage_uri: str, inline: bytes | None) -> bytes:
    store = _STORES.get((storage_uri or "").split(":", 1)[0])
    if store is None:
        raise ArtifactUnavailable(f"Neznámé úložiště artefaktu: {storage_uri!r}")
    return store.get(storage_uri, inline)


# --- výsledek uloženého renderu --------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class ArtifactRef:
    id: uuid.UUID
    kind: str
    content_hash: str
    size_bytes: int
    format: str


@dataclass(frozen=True, slots=True)
class StoredRender:
    """Uložené artefakty jednoho render_key (+ encoderu). `wire` je None, když zařízení nemá encoder."""
    tenant_id: uuid.UUID
    render_key: str
    content_fingerprint: str
    canonical: ArtifactRef
    canonical_data: bytes = field(repr=False)
    wire: ArtifactRef | None = None
    payload: EncodedPayload | None = None
    rendered: bool = False          # True = tímto voláním skutečně proběhl render (ne zásah cache)


@dataclass
class Stats:
    """Čítače procesu (testy, měření): kolikrát se renderovalo a kolikrát stačila cache."""
    renders: int = 0
    memory_hits: int = 0
    db_hits: int = 0
    store_races: int = 0       # 8A-2B-11BP: souběžný zápis téhož artefaktu vyřešený opakováním (execute_store)
    render_ms: list = field(default_factory=list)

    def reset(self) -> None:
        self.renders = self.memory_hits = self.db_hits = self.store_races = 0
        self.render_ms = []


STATS = Stats()
_cache: "OrderedDict[tuple, tuple[float, StoredRender]]" = OrderedDict()
_cache_lock = threading.Lock()


def _cache_key(tenant_id, key: str, encoder: WireEncoder | None) -> tuple:
    return (str(tenant_id), key, encoder.encoder_key if encoder else None, encoder.encoder_version if encoder else None)


def cached(tenant_id, key: str, encoder: WireEncoder | None) -> StoredRender | None:
    """Zásah v paměti procesu: žádné SQL. Záznam starší než TTL se nepoužije (GC viz hlavička)."""
    cache_key = _cache_key(tenant_id, key, encoder)
    with _cache_lock:
        entry = _cache.get(cache_key)
        if entry is None:
            return None
        if time.monotonic() - entry[0] > CACHE_TTL_SECONDS:
            _cache.pop(cache_key, None)
            return None
        _cache.move_to_end(cache_key)
        STATS.memory_hits += 1
        return entry[1]


def _remember(stored: StoredRender, encoder: WireEncoder | None) -> None:
    with _cache_lock:
        _cache[_cache_key(stored.tenant_id, stored.render_key, encoder)] = (time.monotonic(), stored)
        while len(_cache) > CACHE_MAX_ENTRIES:
            _cache.popitem(last=False)


def forget(tenant_id=None, key: str | None = None) -> None:
    """Zahodí záznamy paměti procesu (vše, tenant, nebo jeden render_key)."""
    with _cache_lock:
        if tenant_id is None:
            _cache.clear()
            return
        for cache_key in [k for k in _cache if k[0] == str(tenant_id) and (key is None or k[1] == key)]:
            _cache.pop(cache_key, None)


# --- lookup a zápis -----------------------------------------------------------------------------------------

_A = RenderedArtifact.__table__

_LOOKUP = (
    select(_A.c.id, _A.c.kind, _A.c.content_hash, _A.c.size_bytes, _A.c.format, _A.c.content_fingerprint,
           _A.c.storage_uri, _A.c.data, _A.c.last_referenced_at)
    .where(
        _A.c.tenant_id == bindparam("tenant_id"), _A.c.render_key == bindparam("render_key"),
        (_A.c.kind == KIND_CANONICAL)
        | ((_A.c.kind == KIND_WIRE) & (_A.c.encoder_key == bindparam("encoder_key"))
           & (_A.c.encoder_version == bindparam("encoder_version"))),
    )
)


def _ref(row) -> ArtifactRef:
    return ArtifactRef(row.id, row.kind, row.content_hash, row.size_bytes, row.format)


def lookup(db: Session, tenant_id, key: str, encoder: WireEncoder | None, *, now: datetime | None = None) -> StoredRender | None:
    """Uložený render pro (tenant, render_key, encoder) JEDNÍM dotazem, nebo None. Nic nerenderuje."""
    rows = db.execute(_LOOKUP, {
        "tenant_id": tenant_id, "render_key": key,
        "encoder_key": encoder.encoder_key if encoder else None,
        "encoder_version": encoder.encoder_version if encoder else None,
    }).all()
    canonical = next((row for row in rows if row.kind == KIND_CANONICAL), None)
    wire = next((row for row in rows if row.kind == KIND_WIRE), None)
    if canonical is None or canonical.content_fingerprint is None or (encoder is not None and wire is None):
        return None
    try:
        canonical_data = read_bytes(canonical.storage_uri, canonical.data)
        payload = None
        if wire is not None:
            payload = EncodedPayload(data=read_bytes(wire.storage_uri, wire.data), format=wire.format, checksum=wire.content_hash)
    except ArtifactUnavailable:
        return None
    now = now or datetime.now(timezone.utc)
    stale = [row.id for row in (canonical, wire) if row is not None and row.last_referenced_at < now - TOUCH_INTERVAL]
    if stale:
        db.execute(update(_A).where(_A.c.id.in_(stale)).values(last_referenced_at=now))
    STATS.db_hits += 1
    return StoredRender(
        tenant_id=tenant_id, render_key=key, content_fingerprint=canonical.content_fingerprint,
        canonical=_ref(canonical), canonical_data=canonical_data, wire=_ref(wire) if wire is not None else None,
        payload=payload,
    )


_ID_NAMESPACE = uuid.UUID("8a2b1000-0000-4000-8000-00000000a47f")


def artifact_id(tenant_id, kind: str, content_hash: str, encoder_key: str | None, encoder_version: str | None) -> uuid.UUID:
    """ID artefaktu je odvozené z jeho identity (tenant, druh, hash obsahu, encoder): stejný obsah má vždy
    stejné ID. Zápis proto nepotřebuje RETURNING a odkaz na artefakt je znám dřív, než řádek vznikne."""
    return uuid.uuid5(_ID_NAMESPACE, f"{tenant_id}|{kind}|{content_hash}|{encoder_key or ''}|{encoder_version or ''}")


def _row(tenant_id, rendered_set: RenderedSet, item: Rendered, now: datetime, render_ms: float | None) -> dict:
    artifact_id_ = artifact_id(tenant_id, item.kind, item.content_hash, item.encoder_key, item.encoder_version)
    storage_uri, inline = _STORES[_DEFAULT_SCHEME].put(artifact_id_, item.data)
    canonical = item.kind == KIND_CANONICAL
    return {
        "id": artifact_id_, "tenant_id": tenant_id, "kind": item.kind, "render_key": rendered_set.render_key,
        "content_hash": item.content_hash,
        "content_fingerprint": rendered_set.content_fingerprint if canonical else None,
        "format": item.format, "width": item.width, "height": item.height, "palette": item.palette,
        "size_bytes": len(item.data), "encoder_key": item.encoder_key, "encoder_version": item.encoder_version,
        "storage_uri": storage_uri, "data": inline,
        "render_input": rendered_set.render_input if canonical else None,
        "render_ms": render_ms if canonical else None,
        "created_at": now, "last_referenced_at": now,
    }


_ROW_COLUMNS = (
    "id", "tenant_id", "kind", "render_key", "content_hash", "content_fingerprint", "format", "width", "height", "palette",
    "size_bytes", "encoder_key", "encoder_version", "storage_uri", "data", "render_input", "render_ms", "created_at",
    "last_referenced_at",
)
# Zápis artefaktů je TEXTOVÝ příkaz sestavený jednou na počet řádků (2 = bez WIRE, 3 = s WIRE); hodnoty jdou jako
# typované parametry. Důvod: PostgreSQL `INSERT ... ON CONFLICT` ze SQLAlchemy (dialektový Insert) se necachuje a
# kompiloval by se při každém renderu znovu — to stálo víc než samotná cesta do databáze. Každý řádek je vlastní
# CTE, takže je jde připojit před libovolný příkaz (hot path: zápis artefaktů + zámek zařízení jedním dotazem).
_INSERT_CTES: dict = {}


def insert_ctes(count: int) -> tuple[str, tuple]:
    """("stored_artifact_0 AS (INSERT ...), ...", bindparamy) pro `count` artefaktů. Bez úvodního WITH."""
    cached = _INSERT_CTES.get(count)
    if cached is None:
        columns = ", ".join(_ROW_COLUMNS)
        parts, binds = [], []
        for index in range(count):
            values = ", ".join(f":a{index}_{name}" for name in _ROW_COLUMNS)
            parts.append(
                f"stored_artifact_{index} AS (INSERT INTO rendered_artifacts ({columns}) VALUES ({values}) "
                "ON CONFLICT (tenant_id, kind, content_hash, encoder_key, encoder_version) "
                # 8A-SCALE-1G (WAL): existující artefakt se „dotkne“ nejvýš jednou za TOUCH_INTERVAL, stejně jako při
                # lookupu — dřív se při každém zápisu přepsal řádek s indexovaným sloupcem (non-HOT update + WAL).
                "DO UPDATE SET last_referenced_at = excluded.last_referenced_at "
                "WHERE rendered_artifacts.last_referenced_at < excluded.last_referenced_at - interval '1 hour')")
            binds.extend(bindparam(f"a{index}_{name}", type_=_A.c[name].type) for name in _ROW_COLUMNS)
        cached = _INSERT_CTES[count] = (", ".join(parts), tuple(binds))
    return cached


_STORE_STATEMENTS: dict = {}


def insert_statement(tenant_id, rendered_set: RenderedSet, *, render_ms: float | None = None,
                     now: datetime | None = None):
    """
    (počet řádků, parametry zápisu, StoredRender platný po provedení) — příkaz dává `insert_ctes(počet)`.
    Existující obsah se nepřepisuje, jen se mu posune `last_referenced_at`. ID řádků jsou odvozená z obsahu
    (`artifact_id`), takže výsledek je znám bez RETURNING — volající smí příkaz připojit jako CTE k vlastnímu
    příkazu (hot path: zápis artefaktů + opětovné zamčení zařízení jedním dotazem).
    """
    now = now or datetime.now(timezone.utc)
    items = [item for item in (rendered_set.canonical, rendered_set.panel, rendered_set.wire) if item is not None]
    rows = [_row(tenant_id, rendered_set, item, now, render_ms) for item in items]
    parameters = {f"a{index}_{name}": row[name] for index, row in enumerate(rows) for name in _ROW_COLUMNS}
    refs = {row["kind"]: ArtifactRef(row["id"], row["kind"], row["content_hash"], row["size_bytes"], row["format"]) for row in rows}
    wire = rendered_set.wire
    return len(rows), parameters, StoredRender(
        tenant_id=tenant_id, render_key=rendered_set.render_key, content_fingerprint=rendered_set.content_fingerprint,
        canonical=refs[KIND_CANONICAL], canonical_data=rendered_set.canonical.data, wire=refs.get(KIND_WIRE),
        payload=EncodedPayload(data=wire.data, format=wire.format, checksum=wire.content_hash) if wire else None,
        rendered=True,
    )


def store(db: Session, tenant_id, rendered_set: RenderedSet, *, render_ms: float | None = None,
          now: datetime | None = None) -> StoredRender:
    """Zapíše artefakty JEDNÍM příkazem (viz `insert_statement`). Necommituje."""
    count, parameters, stored = insert_statement(tenant_id, rendered_set, render_ms=render_ms, now=now)
    statement = _STORE_STATEMENTS.get(count)
    if statement is None:
        ctes, binds = insert_ctes(count)
        statement = _STORE_STATEMENTS[count] = text(f"WITH {ctes} SELECT 1").bindparams(*binds)
    execute_store(db, statement, parameters)
    return stored


def execute_store(db: Session, statement, parameters):
    """
    Provede příkaz, který zapisuje artefakty (insert_ctes), odolně vůči souběhu (8A-2B-11BP).

    Tabulka má DVĚ unikátní omezení se stejným významem (primární klíč odvozený z identity obsahu a unikátní index
    obsahu), ale ON CONFLICT ... DO UPDATE smí mít jen jednoho arbitra. Když dva procesy zapisují TÝŽ nový artefakt
    ve stejném okamžiku, poražený narazí na to druhé omezení a PostgreSQL vyhodí UniqueViolation místo konfliktu.
    V tu chvíli už řádek vítěze existuje: po rollbacku tentýž příkaz konflikt uvidí a jen posune last_referenced_at.
    Volá se s čistou session (žádné rozdělané změny, žádné zámky) — rollback proto nic neztratí. Jedno opakování.
    """
    try:
        return db.execute(statement, parameters)
    except IntegrityError as error:
        if "rendered_artifacts" not in str(error.orig):
            raise
        db.rollback()
        STATS.store_races += 1
        return db.execute(statement, parameters)


def render(render_input: RenderInput, encoder: WireEncoder | None = None) -> tuple[RenderedSet, float]:
    """
    Render mimo databázi: (artefakty, čas renderu v ms). Čisté CPU — volá se BEZ otevřené transakce a bez
    zámků. Adaptér, jehož encoder wire formát neumí (EncoderNotSupported), dostane obsah bez WIRE artefaktu;
    operace pak při odeslání skončí FAILED / NOT_SUPPORTED bez kontaktu hardware. Nic se nevymýšlí.
    """
    started = time.perf_counter()
    try:
        rendered_set = render_artifacts(render_input, encoder)
    except EncoderNotSupported:
        rendered_set = render_artifacts(render_input, None, with_panel=bool(getattr(encoder, "consumes_panel", False)))
    render_ms = (time.perf_counter() - started) * 1000.0
    STATS.renders += 1
    STATS.render_ms.append(render_ms)
    return rendered_set, render_ms


def remember(stored: StoredRender, encoder: WireEncoder | None) -> None:
    """Zapamatuje ULOŽENÝ (commitnutý) render v paměti procesu — další zařízení se stejným vstupem nedělá žádné SQL."""
    _remember(stored, encoder)


class RenderInTransactionError(RuntimeError):
    """Render by běžel v otevřené DB transakci (držela by zámky a spojení po dobu CPU práce)."""


def ensure_rendered(db: Session, tenant_id, render_input: RenderInput, encoder: WireEncoder | None = None, *,
                    key: str | None = None) -> StoredRender:
    """
    Artefakty pro vstup: z paměti, z DB, nebo nově vyrenderované a uložené. Volá se BEZ rozdělané
    transakce (vlastní krátké transakce si řídí sama a commituje). Vyhazuje RenderError /
    EncoderNotSupported; nic neukládá, když render selže.
    """
    key = key or compute_render_key(render_input)
    hit = cached(tenant_id, key, encoder)
    if hit is not None:
        return hit
    if db.new or db.dirty or db.deleted:
        raise RenderInTransactionError("ensure_rendered: session má rozdělané změny")
    stored = lookup(db, tenant_id, key, encoder)
    db.commit()  # konec čtecí transakce (a případný posun last_referenced_at) PŘED renderem
    if stored is None:
        rendered_set, render_ms = render(render_input, encoder)
        stored = store(db, tenant_id, rendered_set, render_ms=render_ms)
        db.commit()
        logger.info("render_artifacts_stored", extra={
            "tenant_id": str(tenant_id), "render_key": key, "render_ms": round(render_ms, 2),
            "canonical_bytes": len(rendered_set.canonical.data),
        })
    _remember(stored, encoder)
    return stored


# --- čtení pro odeslání a náhled ---------------------------------------------------------------------------

def load_operation_payload(db: Session, tenant_id, canonical_id, wire_id):
    """Pro odeslání uložené operace JEDNÍM dotazem: (otisk kanonického obsahu, kanonické bajty nebo None,
    wire EncodedPayload nebo None). Chybějící řádek / data -> ArtifactUnavailable."""
    ids = [value for value in (canonical_id, wire_id) if value is not None]
    rows = {row.id: row for row in db.execute(
        select(_A.c.id, _A.c.kind, _A.c.content_hash, _A.c.format, _A.c.content_fingerprint, _A.c.storage_uri,
               _A.c.data).where(_A.c.tenant_id == tenant_id, _A.c.id.in_(ids))
    )}
    canonical = rows.get(canonical_id)
    if canonical is None or canonical.kind != KIND_CANONICAL:
        raise ArtifactUnavailable("Kanonický artefakt operace není k dispozici")
    wire = rows.get(wire_id) if wire_id is not None else None
    if wire_id is not None and (wire is None or wire.kind != KIND_WIRE):
        raise ArtifactUnavailable("Wire artefakt operace není k dispozici")
    payload = None
    if wire is not None:
        payload = EncodedPayload(data=read_bytes(wire.storage_uri, wire.data), format=wire.format, checksum=wire.content_hash)
    canonical_data = read_bytes(canonical.storage_uri, canonical.data) if wire is None else None
    return canonical.content_fingerprint, canonical_data, payload


def artifact_bytes(db: Session, tenant_id, artifact_id) -> bytes | None:
    """Bajty jednoho artefaktu tenantu, nebo None (neexistuje / cizí tenant / bez dat)."""
    if artifact_id is None:
        return None
    row = db.execute(
        select(_A.c.storage_uri, _A.c.data).where(_A.c.tenant_id == tenant_id, _A.c.id == artifact_id)
    ).first()
    if row is None:
        return None
    try:
        return read_bytes(row.storage_uri, row.data)
    except ArtifactUnavailable:
        return None


def describe(db: Session, tenant_id, artifact_ids) -> dict:
    """Metadata artefaktů (bez bajtů) podle ID, tenant-scoped: {id: {...}}."""
    ids = [value for value in artifact_ids if value is not None]
    if not ids:
        return {}
    rows = db.execute(
        select(_A.c.id, _A.c.kind, _A.c.content_hash, _A.c.size_bytes, _A.c.format, _A.c.width, _A.c.height,
               _A.c.palette, _A.c.encoder_key, _A.c.encoder_version, _A.c.render_key)
        .where(_A.c.tenant_id == tenant_id, _A.c.id.in_(ids))
    )
    return {row.id: {
        "id": row.id, "kind": row.kind, "content_hash": row.content_hash, "size_bytes": row.size_bytes,
        "format": row.format, "width": row.width, "height": row.height, "palette": row.palette,
        "encoder_key": row.encoder_key, "encoder_version": row.encoder_version, "render_key": row.render_key,
    } for row in rows}


def load_sibling(db: Session, tenant_id, canonical_id, kind: str):
    """Artefakt daného druhu (CANONICAL | PANEL) se stejným render_key jako kanonický: (řádek, bajty) nebo None."""
    source = _A.alias("source")
    row = db.execute(
        select(_A.c.id, _A.c.kind, _A.c.content_hash, _A.c.size_bytes, _A.c.format, _A.c.storage_uri, _A.c.data)
        .select_from(source.join(_A, (_A.c.tenant_id == source.c.tenant_id) & (_A.c.render_key == source.c.render_key)))
        .where(source.c.id == canonical_id, source.c.tenant_id == tenant_id, _A.c.kind == kind)
        .order_by(_A.c.created_at.desc()).limit(1)
    ).first()
    if row is None:
        return None
    try:
        return row, read_bytes(row.storage_uri, row.data)
    except ArtifactUnavailable:
        return None


def panel_preview(db: Session, tenant_id, canonical_id) -> tuple[str, bytes] | None:
    """
    8A-2B-9B: PANEL náhled na vyžádání — (sha256, PNG v paletě a orientaci panelu) spočítaný z kanonického
    artefaktu a profilu uloženého v jeho `render_input`. Nic neukládá (GET zůstává jen čtením); deterministický,
    takže ETag je stabilní. None, když kanonický artefakt (nebo jeho data / profil) není k dispozici.
    """
    row = db.execute(
        select(_A.c.storage_uri, _A.c.data, _A.c.render_input)
        .where(_A.c.tenant_id == tenant_id, _A.c.id == canonical_id, _A.c.kind == KIND_CANONICAL)
    ).first()
    if row is None or not (row.render_input or {}).get("profile"):
        return None
    try:
        panel = to_panel(read_bytes(row.storage_uri, row.data), RenderProfile(**row.render_input["profile"]))
    except (ArtifactUnavailable, RenderError, TypeError):
        return None
    return hashlib.sha256(panel.data).hexdigest(), panel.data


# --- GC ---------------------------------------------------------------------------------------------------------

_PROTECTED = """
    SELECT 1 FROM rendered_artifacts b
    JOIN hardware_operations o ON o.{column} = b.id
    JOIN esl_devices d ON d.id = o.device_id
    WHERE b.tenant_id = a.tenant_id AND b.render_key = a.render_key
      AND (o.status NOT IN :terminal
           OR d.desired_fingerprint = o.desired_fingerprint
           OR d.confirmed_fingerprint = o.desired_fingerprint
           OR NOT EXISTS (SELECT 1 FROM hardware_operations n
                          WHERE n.device_id = o.device_id AND n.kind = o.kind AND n.created_at > o.created_at))
"""

# 8A-2B-11: desired / potvrzený obsah zařízení BEZ hardware operace (prodejna mimo LIVE): odkaz nese render zařízení.
_PROTECTED_BY_RENDER = """
    SELECT 1 FROM rendered_artifacts b
    JOIN esl_renders r ON r.canonical_artifact_id = b.id
    JOIN esl_devices d ON d.id = r.esl_device_id
    WHERE b.tenant_id = a.tenant_id AND b.render_key = a.render_key
      AND (d.desired_fingerprint = b.content_fingerprint OR d.confirmed_fingerprint = b.content_fingerprint)
"""

_GC_CANDIDATES = text(f"""
    SELECT a.id, a.size_bytes FROM rendered_artifacts a
    WHERE a.last_referenced_at < :cutoff
      AND (CAST(:tenant_id AS uuid) IS NULL OR a.tenant_id = CAST(:tenant_id AS uuid))
      AND NOT EXISTS ({_PROTECTED.format(column="wire_artifact_id")})
      AND NOT EXISTS ({_PROTECTED.format(column="canonical_artifact_id")})
      AND NOT EXISTS ({_PROTECTED_BY_RENDER})
    ORDER BY a.last_referenced_at, a.id
    LIMIT :batch
    FOR UPDATE OF a SKIP LOCKED
""").bindparams(bindparam("terminal", expanding=True))


def gc_grace_days() -> float:
    return max(MIN_GRACE_DAYS, float(settings.RENDER_ARTIFACT_GC_GRACE_DAYS))


def collect_garbage(db: Session, *, grace_days: float | None = None, batch_size: int = 500, max_batches: int = 20,
                    dry_run: bool = False, tenant_id=None, now: datetime | None = None) -> dict:
    """
    Smaže nereferencované artefakty starší než grace, po dávkách (commit na dávku, nejvýš `max_batches`).
    `dry_run=True` jen spočítá první dávku a nic nemaže. Vrací {deleted, freed_bytes, batches, ...}.
    """
    grace = max(MIN_GRACE_DAYS, gc_grace_days() if grace_days is None else float(grace_days))
    now = now or datetime.now(timezone.utc)
    params = {"cutoff": now - timedelta(days=grace), "terminal": list(TERMINAL_STATUSES), "batch": batch_size,
              "tenant_id": str(tenant_id) if tenant_id else None}
    report = {"mode": "dry-run" if dry_run else "apply", "grace_days": grace, "cutoff": params["cutoff"].isoformat(),
              "deleted": 0, "freed_bytes": 0, "batches": 0}
    for _ in range(max_batches):
        rows = db.execute(_GC_CANDIDATES, params).all()
        if dry_run:
            db.rollback()
            return {**report, "eligible_in_first_batch": len(rows), "eligible_bytes": sum(row.size_bytes for row in rows)}
        if not rows:
            db.rollback()
            break
        db.execute(_A.delete().where(_A.c.id.in_([row.id for row in rows])))
        db.commit()
        report["deleted"] += len(rows)
        report["freed_bytes"] += sum(row.size_bytes for row in rows)
        report["batches"] += 1
        if len(rows) < batch_size:
            break
    if report["deleted"]:
        forget()
    return report
