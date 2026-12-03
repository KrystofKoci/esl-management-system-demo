"""
8A-2B-11: porovnání cen s pokladnou — API.

    GET  /api/pos/source                          zdroj cen pokladny tenantu (správce)
    PUT  /api/pos/source                          nastavení zdroje (správce): CSV | SIMULATED (jen vývojové prostředí)
    POST /api/pos/prices/import                   nahrání cen pokladny z CSV (správce; tělo = soubor, UTF-8)
    POST /api/pos/comparison/run                  ruční spuštění porovnání (správce)
    GET  /api/pos/comparison/runs                 poslední běhy (správce)
    GET  /api/stores/{id}/pos-comparison          rozdíly jedné prodejny (stránkované) + souhrn a poslední běh
    GET  /api/stores/{id}/pos-comparison/export   tytéž rozdíly jako CSV

„Správce“ = TENANT_ADMIN / SUPER_ADMIN. Čtení rozdílů prodejny: každý přihlášený uživatel ve svém store scope
(cizí tenant i neexistující prodejna = 404, stejný tenant mimo scope = 403). Vše tenant-scoped.
Rozdíly se jen zobrazují — nic se neopravuje.
"""
import csv
import io
import re
import tempfile
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.core.config import settings
from app.core.deps import CurrentUser, get_current_user, require_store_access
from app.db.session import get_db
from app.hardware import store_mode
from app.models.audit import AuditAction
from app.models.esl import ESLDevice
from app.models.pos import PosComparisonRun, PosPriceDifference
from app.models.product import Product
from app.models.store import Store
from app.services import pos_comparison_service, pos_price_source
from app.services.audit_service import write_audit_log
from app.services.store_mode_service import can_change_mode

router = APIRouter(tags=["pos-comparison"])
PAGE_DEFAULT, PAGE_MAX = 50, 500
EXPORT_MAX_ROWS = 50_000
KIND_LABELS = {"PRICE_PARITY": "Cena systém × pokladna", "SHELF_POS": "Regál × pokladna",
               # 8A-2B-11B: volitelná pole zdroje pokladny, jen informačně.
               "UNIT_PRICE": "Jednotková cena cenovka × pokladna", "REFERENCE_PRICE": "Referenční cena cenovka × pokladna"}
KIND_PATTERN = "^(PRICE_PARITY|SHELF_POS|UNIT_PRICE|REFERENCE_PRICE)$"
CATEGORY_LABELS = {"DIFFERS": "Liší se", "ONLY_OURS": "Jen u nás", "ONLY_POS": "Jen v pokladně", "ROUNDING": "Jen zaokrouhlení"}


def _admin(current: CurrentUser) -> None:
    if not can_change_mode(current.role_name):
        raise HTTPException(status_code=403, detail="Tuto akci smí provést jen správce tenantu")


def _store_or_404(db: Session, current: CurrentUser, store_id: uuid.UUID) -> Store:
    store = db.query(Store).filter(Store.tenant_id == current.tenant_id, Store.id == store_id).first()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    require_store_access(store_id, current, db)
    return store


def _run_out(run: PosComparisonRun | None) -> dict | None:
    if run is None:
        return None
    return {
        "id": str(run.id), "origin": run.origin, "status": run.status, "started_at": run.started_at.isoformat(),
        "finished_at": run.finished_at.isoformat() if run.finished_at else None, "stores_compared": run.stores_compared,
        "pairs_compared": run.pairs_compared, "differences_open": run.differences_open, "differences_new": run.differences_new,
        "differences_resolved": run.differences_resolved, "counts": run.counts, "statements": run.statements,
        "duration_ms": run.duration_ms,
    }


class SourceConfig(BaseModel):
    kind: str = Field(pattern="^(CSV|SIMULATED)$")
    config: dict = Field(default_factory=dict)
    is_active: bool = True


@router.get("/api/pos/source")
def get_source(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    _admin(current)
    row = pos_price_source.source_of(db, current.tenant_id)
    return {
        "configured": row is not None, "kind": row.kind if row else None, "config": row.config if row else {},
        "is_active": row.is_active if row else False,
        "last_synced_at": row.last_synced_at.isoformat() if row and row.last_synced_at else None,
        "simulated_available": pos_price_source.simulated_allowed(), "csv_columns": list(pos_price_source.CSV_COLUMNS),
        "interval_seconds": settings.POS_COMPARE_INTERVAL_SECONDS,
        "threshold_seconds": settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS,
    }


@router.put("/api/pos/source")
def put_source(payload: SourceConfig, request: Request, db: Session = Depends(get_db),
               current: CurrentUser = Depends(get_current_user)):
    _admin(current)
    try:
        row = pos_price_source.configure_source(db, current.tenant_id, payload.kind, payload.config, is_active=payload.is_active)
    except pos_price_source.PosSourceError as error:
        raise HTTPException(status_code=422, detail=str(error)) from None
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.INTEGRATION_UPDATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="PosPriceSource", entity_id=str(row.id),
        source="MANUAL", ip_address=request.client.host if request.client else None,
        new_value={"kind": row.kind, "is_active": row.is_active, "differences": len(row.config.get("differences", []))},
    )
    return {"kind": row.kind, "config": row.config, "is_active": row.is_active}


@router.post("/api/pos/prices/import")
async def import_prices(request: Request, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Tělo požadavku = CSV soubor (UTF-8; sloupce store_external_id, ean, price, valid_from). Vadné řádky se
    odmítnou s číslem řádku, ostatní se uloží. Zdroj tenantu se při prvním importu nastaví na CSV."""
    _admin(current)
    # 8A-SCALE-2F (ADR 8A-SCALE-2F/6): limit tenantu (konfigurace zdroje, jinak bezpečný výchozí) a tělo PROUDEM do
    # dočasného souboru (v paměti nejvýš 1 MB, zbytek na disku) — import pak čte soubor po dávkách se stálou pamětí.
    def tenant_limit() -> int:
        value = pos_price_source.import_limit(db, current.tenant_id)
        db.rollback()                                 # bez otevřené transakce po dobu přenosu souboru
        return value

    limit = await run_in_threadpool(tenant_limit)
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit:
        raise HTTPException(status_code=413, detail=pos_price_source.too_large_message(limit))
    spool = tempfile.SpooledTemporaryFile(max_size=1_000_000)
    try:
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > limit:
                raise HTTPException(status_code=413, detail=pos_price_source.too_large_message(limit))
            spool.write(chunk)
        spool.seek(0)

        def store() -> dict:
            if pos_price_source.source_of(db, current.tenant_id) is None:
                pos_price_source.configure_source(db, current.tenant_id, pos_price_source.KIND_CSV, {})
            return pos_price_source.import_csv(db, current.tenant_id, spool, requested_by=current.user.id)

        try:
            summary = await run_in_threadpool(store)      # DB práce mimo event loop
        except pos_price_source.PosSourceError as error:
            raise HTTPException(status_code=422, detail=str(error)) from None
    finally:
        spool.close()
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.INTEGRATION_UPDATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="PosPriceImport",
        entity_id=summary["import_id"], source="IMPORT", ip_address=request.client.host if request.client else None,
        details={key: summary[key] for key in ("rows_total", "rows_inserted", "rows_unchanged", "rows_rejected")},
    )
    return summary


@router.post("/api/pos/comparison/run")
def run_comparison(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    _admin(current)
    try:
        return pos_comparison_service.run_for_tenant(db, current.tenant_id, origin="MANUAL", requested_by=current.user.id)
    except pos_price_source.PosSourceError as error:
        raise HTTPException(status_code=422, detail=str(error)) from None


@router.get("/api/pos/comparison/runs")
def list_runs(limit: int = Query(20, ge=1, le=100), db: Session = Depends(get_db),
              current: CurrentUser = Depends(get_current_user)):
    _admin(current)
    runs = db.execute(select(PosComparisonRun).where(PosComparisonRun.tenant_id == current.tenant_id)
                      .order_by(PosComparisonRun.started_at.desc()).limit(limit)).scalars().all()
    return {"items": [_run_out(run) for run in runs]}


UNLABELLED = "ONLY_POS"


def _differences_query(tenant_id, store_id, *, kind: str | None, category: str | None, status: str):
    difference = PosPriceDifference
    query = (
        select(difference, Product.name, ESLDevice.hardware_id)
        .outerjoin(Product, and_(Product.id == difference.product_id, Product.tenant_id == difference.tenant_id))
        .outerjoin(ESLDevice, and_(ESLDevice.id == difference.device_id, ESLDevice.tenant_id == difference.tenant_id))
        .where(difference.tenant_id == tenant_id, difference.store_id == store_id)
    )
    if status == "open":
        query = query.where(difference.resolved_at.is_(None))
    elif status == "resolved":
        query = query.where(difference.resolved_at.isnot(None))
    if kind is not None:
        query = query.where(difference.kind == kind)
    else:
        # 8A-2B-11B: informační druhy (jednotková / referenční cena z pokladny) jen na vyžádání filtrem kind.
        query = query.where(difference.kind.in_(("PRICE_PARITY", "SHELF_POS")))
    if category is not None:
        query = query.where(difference.category == category)
    else:
        # 8A-2B-11P: produkt pokladny BEZ CENOVKY v prodejně (ONLY_POS) není nesoulad — do výchozího výpisu ani exportu
        # nepatří; zůstává jako informační filtr (category=ONLY_POS, v UI „Bez cenovky“).
        query = query.where(difference.category != UNLABELLED)
    return query


def _difference_out(difference: PosPriceDifference, product_name: str | None, hardware_id: str | None,
                    last_run: PosComparisonRun | None = None) -> dict:
    price = lambda value: float(value) if value is not None else None  # noqa: E731
    # 8A-SCALE-2F bod 5: běh trvající rozdíl beze změny nepřepisuje. Otevřený rozdíl, který poslední dokončený běh
    # neuzavřel, ten běh našel — „naposledy viděn“ je tedy nejpozději jeho začátek.
    seen = difference.last_seen_at
    if difference.resolved_at is None and last_run is not None and last_run.started_at > seen:
        seen = last_run.started_at
    return {
        "id": str(difference.id), "kind": difference.kind, "category": difference.category,
        "product_id": str(difference.product_id) if difference.product_id else None, "product_code": difference.product_code,
        "product_name": product_name, "device_id": str(difference.device_id) if difference.device_id else None,
        "hardware_id": hardware_id, "our_price": price(difference.our_price), "pos_price": price(difference.pos_price),
        "shelf_price": price(difference.shelf_price), "difference": price(difference.difference),
        "pos_valid_from": difference.pos_valid_from.isoformat() if difference.pos_valid_from else None,
        "mismatch_since": difference.mismatch_since.isoformat(), "detected_at": difference.detected_at.isoformat(),
        "last_seen_at": seen.isoformat(),
        "resolved_at": difference.resolved_at.isoformat() if difference.resolved_at else None,
        "window_seconds": difference.window_seconds,
    }


@router.get("/api/stores/{store_id}/pos-comparison")
def store_comparison(
    store_id: uuid.UUID, kind: str | None = Query(None, pattern=KIND_PATTERN),
    category: str | None = Query(None, pattern="^(DIFFERS|ONLY_OURS|ONLY_POS|ROUNDING)$"),
    status: str = Query("open", pattern="^(open|resolved|all)$"),
    limit: int = Query(PAGE_DEFAULT, ge=1, le=PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """Rozdíly prodejny (produkt, naše cena, pokladna, cena na regálu, rozdíl, od kdy) + počty podle druhu a
    kategorie a poslední běh porovnání tenantu. Pevný počet dotazů."""
    store = _store_or_404(db, current, store_id)
    difference = PosPriceDifference
    base = _differences_query(current.tenant_id, store_id, kind=kind, category=category, status=status)
    total = db.execute(select(func.count()).select_from(base.subquery())).scalar()
    rows = db.execute(base.order_by(difference.resolved_at.isnot(None), difference.mismatch_since, difference.product_code,
                                    difference.id).limit(limit).offset(offset)).all()
    counts: dict = {}
    for row in db.execute(select(difference.kind, difference.category, func.count()).where(
            difference.tenant_id == current.tenant_id, difference.store_id == store_id, difference.resolved_at.is_(None),
    ).group_by(difference.kind, difference.category)):
        counts.setdefault(row[0], {})[row[1]] = row[2]
    last_run = db.execute(select(PosComparisonRun).where(
        PosComparisonRun.tenant_id == current.tenant_id, PosComparisonRun.status == "DONE",
    ).order_by(PosComparisonRun.started_at.desc()).limit(1)).scalar_one_or_none()
    source = pos_price_source.source_of(db, current.tenant_id)
    return {
        "store_id": str(store.id), "store_name": store.name, "dispatch_mode": store.dispatch_mode,
        "compares_with_pos": store_mode.compares_with_pos(store.dispatch_mode),
        "shelf_compared": store.dispatch_mode == store_mode.LIVE,
        "source_kind": source.kind if source is not None and source.is_active else None,
        "threshold_seconds": settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS,
        "items": [_difference_out(*row, last_run) for row in rows], "total": total, "limit": limit, "offset": offset,
        "counts": counts, "unlabelled_count": counts.get("PRICE_PARITY", {}).get(UNLABELLED, 0), "last_run": _run_out(last_run), "can_run": can_change_mode(current.role_name),
    }


@router.get("/api/stores/{store_id}/pos-comparison/export")
def export_store_comparison(
    store_id: uuid.UUID, kind: str | None = Query(None, pattern=KIND_PATTERN),
    category: str | None = Query(None, pattern="^(DIFFERS|ONLY_OURS|ONLY_POS|ROUNDING)$"),
    status: str = Query("open", pattern="^(open|resolved|all)$"),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """CSV (UTF-8 s BOM, oddělovač `;`) se stejnými filtry jako seznam; nejvýš EXPORT_MAX_ROWS řádků."""
    store = _store_or_404(db, current, store_id)
    difference = PosPriceDifference
    rows = db.execute(
        _differences_query(current.tenant_id, store_id, kind=kind, category=category, status=status)
        .order_by(difference.resolved_at.isnot(None), difference.mismatch_since, difference.product_code, difference.id)
        .limit(EXPORT_MAX_ROWS)).all()
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=";", lineterminator="\r\n")
    writer.writerow(["prodejna", "druh", "kategorie", "ean", "produkt", "cenovka", "nase_cena", "cena_pokladna", "cena_regal",
                     "rozdil", "pokladna_plati_od", "nesoulad_od", "vyreseno", "okno_nesouladu_s"])
    money = lambda value: "" if value is None else f"{value:.2f}"  # noqa: E731
    stamp = lambda value: value.isoformat() if value else ""  # noqa: E731
    for item, product_name, hardware_id in rows:
        writer.writerow([
            store.external_id or store.name, KIND_LABELS[item.kind], CATEGORY_LABELS[item.category], item.product_code,
            product_name or "", hardware_id or "", money(item.our_price), money(item.pos_price), money(item.shelf_price),
            money(item.difference), stamp(item.pos_valid_from), stamp(item.mismatch_since), stamp(item.resolved_at),
            "" if item.window_seconds is None else item.window_seconds,
        ])
    label = re.sub(r"[^A-Za-z0-9._-]", "_", store.external_id or str(store.id))
    filename = f"porovnani-s-pokladnou-{label}.csv"
    # BOM (U+FEFF) na začátku: Excel pak soubor otevře jako UTF-8.
    return Response(content=chr(0xFEFF) + buffer.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store"})
