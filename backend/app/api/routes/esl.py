import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from sqlalchemy.exc import IntegrityError

from app.db.session import get_db
from app.core.deps import get_current_user, require_permission, require_store_access, get_store_scope_ids, CurrentUser
from app.models.auth import PermissionCode
from app.models.esl import (
    ESLDevice, ESLTemplate, ESLTemplateVersion, ESLAssignment, ESLUpdateJob, ESLUpdateJobItem, ESLStatus, ESLRender,
    SyncStatus,
)
from app.models.product import Product
from app.models.store import Department, Aisle, Shelf, ShelfPosition, Store
from app.schemas.esl import (
    ESLDeviceCreate, ESLDeviceOut, ESLDevicePage, ESLAssignRequest, ESLTemplateCreate, ESLTemplateVersionCreate,
)
from app.hardware.operations import HardwareOperationKind, OperationStatus, normalized_failure_of
from app.hardware.registry import get_adapter_v2
from app.models.hardware_operation import HardwareOperation
from app.models.rendered_artifact import RenderedArtifact
from app.services import artifact_service, price_compliance, store_mode_lookup, store_summary_service
from app.hardware.simulator_topology import attach_device
from app.services import hardware_operation_service as hw_ops
from app.services.device_lifecycle_service import begin_provisioning
from app.services.esl_update_service import (
    create_update_job, process_update_job, retry_job_item, get_pending_update_device_query, settle_job_statuses,
)
from app.services.audit_service import write_audit_log
from app.services.timeline_service import build_device_timeline, SOURCE_SYSTEM_EVENT, SOURCE_AUDIT_LOG
from app.models.audit import AuditAction
from app.services.simulator_access import can_simulate, simulator_view_available

router = APIRouter(prefix="/api/esl", tags=["esl"])


def _device_out(d: ESLDevice, *, product_name: str | None = None, product_ean: str | None = None) -> ESLDeviceOut:
    return ESLDeviceOut(
        id=str(d.id), hardware_id=d.hardware_id, manufacturer=d.manufacturer, model=d.model,
        adapter_type=d.adapter_type, status=d.status.value, battery_percentage=d.battery_percentage,
        last_seen=d.last_seen.isoformat() if d.last_seen else None,
        store_id=str(d.store_id) if d.store_id else None,
        assigned_product_id=str(d.assigned_product_id) if d.assigned_product_id else None,
        desired_price=float(d.desired_price) if d.desired_price is not None else None,
        actual_price=float(d.actual_price) if d.actual_price is not None else None,
        sync_status=d.sync_status.value, last_error=d.last_error, capabilities=d.capabilities or {},
        product_name=product_name, product_ean=product_ean,
        display_sync_state=d.display_sync_state, desired_fingerprint=d.desired_fingerprint,
        desired_version=d.desired_version,
        desired_changed_at=d.desired_changed_at.isoformat() if d.desired_changed_at else None,
        confirmed_fingerprint=d.confirmed_fingerprint,
        confirmed_at=d.confirmed_at.isoformat() if d.confirmed_at else None,
        confirmation_level=d.confirmation_level, lifecycle_status=d.lifecycle_status,
        price_compliance_issues=[code for code, bit in price_compliance.ISSUES.items()
                                 if (d.price_compliance_issues or 0) & bit],
    )


# PERF-2B: souhrn produktu pro seznam/lookup JEDNÍM outer joinem (žádné N+1). Join podmínka
# obsahuje i tenant — produkt jiného tenantu se nikdy nepřipojí, ani při nekonzistentních datech.
_PRODUCT_SUMMARY_JOIN = and_(Product.id == ESLDevice.assigned_product_id, Product.tenant_id == ESLDevice.tenant_id)

# Allowlist řazení (klient posílá jen klíč, nikdy název sloupce); `id` = unikátní tie-breaker.
_SORT_COLUMNS = {
    "hardware_id": ESLDevice.hardware_id,
    "status": ESLDevice.status,
    "sync_status": ESLDevice.sync_status,
    "battery": ESLDevice.battery_percentage,
    "last_seen": ESLDevice.last_seen,
}
ESL_PAGE_DEFAULT = 50
ESL_PAGE_MAX = 200


# Store-scope pro ČTENÍ (list/detail/timeline/simulator/search) — sdílená
# politika pro 5 read endpointů níže, aby store-scope pravidlo bylo na jednom
# místě a mezi endpointy se nerozešlo. Politika samotná (kdo je tenant-wide vs.
# store-scoped) žije v `get_store_scope_ids` (app/core/deps.py), sdílené i s
# dashboard.py/audit.py — zdejší dvě funkce jen aplikují stejnou politiku na
# ESLDevice dotazy specifické pro tento router.
#
# DŮLEŽITÉ: na rozdíl od ZÁPISOVÝCH endpointů (`assign`/`update`/`identify`/...,
# které volají `require_store_access` jen když `d.store_id is not None` a jinak
# NULL-store zařízení nechávají mimo scope kontroly — to zůstává beze změny),
# pro ČTENÍ je `store_id=NULL` pro STORE_MANAGER/STORE_OPERATOR vždy zakázané.
# Cíl: žádná asymetrie mezi "není v seznamu" a "jde načíst přímo přes UUID".


def _require_device_read_access(d: ESLDevice, current: CurrentUser) -> None:
    """Store-scope check pro čtení JEDNOHO zařízení (detail/timeline/simulator)."""
    allowed_ids = get_store_scope_ids(current)
    if allowed_ids is None:
        return
    if d.store_id is None or d.store_id not in allowed_ids:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")     # 8A-2B-12A: mimo rozsah = jako neexistující


def _require_device_write_access(d: ESLDevice, current: CurrentUser, db: Session) -> None:
    """
    SEC-PROD-4: JEDINÝ helper pro ESL mutace (assign/update/identify/refresh-status/unassign/retry).
    Invariant: store-scoped role (STORE_MANAGER/STORE_OPERATOR/READ_ONLY) smí měnit ESL jen,
    pokud device.store_id patří do jejího store scope; storeless ESL (store_id=NULL) patří
    VÝHRADNĚ tenant-wide rolím. Volá se AŽ po tenant-scoped lookupu (cizí tenant = 404 dřív);
    mimo scope ve vlastním tenantu = 403 (stejný kontrakt jako require_store_access).
    """
    if get_store_scope_ids(current) is None:
        return
    if d.store_id is None:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")     # 8A-2B-12A: mimo rozsah = jako neexistující
    require_store_access(d.store_id, current, db, not_found="ESL zařízení nenalezeno")


def _store_scope_read_filter(query, current: CurrentUser):
    """Stejná politika jako `_require_device_read_access`, pro list/search dotazy —
    vlastní stores zahrnuty, cizí i store_id=NULL vyloučeny (`.in_()` s NULL
    nikdy nesouhlasí, takže NULL-store zařízení jsou vyloučena automaticky)."""
    allowed_ids = get_store_scope_ids(current)
    if allowed_ids is None:
        return query
    return query.filter(ESLDevice.store_id.in_(allowed_ids))


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@router.get("", response_model=ESLDevicePage)
def list_devices(
    store_id: uuid.UUID | None = None,
    status_filter: str | None = Query(None, pattern="^(ONLINE|OFFLINE|LOW_BATTERY|ERROR|UPDATING|UNKNOWN)$"),
    pending_update: bool | None = None,
    sync_status: str | None = Query(None, pattern="^(IN_SYNC|OUT_OF_SYNC|UNKNOWN)$"),
    assigned: bool | None = None,
    product_id: uuid.UUID | None = None,
    hardware_id: str | None = Query(None, min_length=1, max_length=100),
    q: str | None = Query(None, max_length=100),
    display_sync_state: str | None = Query(None, pattern="^(IN_SYNC|PENDING|UNCONFIRMED|DRIFT|FAILED|UNKNOWN)$"),
    backoff: bool | None = None,
    unreachable: bool | None = None,
    attention: bool | None = None,
    compliance_issue: str | None = Query(
        None, pattern="^(REFERENCE_MISSING|UNIT_PRICE_MISSING|PRODUCE_INFO_MISSING|LABEL_TOO_SMALL_DISCOUNT|LABEL_TOO_SMALL_REQUIRED)$"),
    with_waiting: bool = False,
    sort: str = Query("hardware_id", pattern="^-?(hardware_id|status|sync_status|battery|last_seen)$"),
    limit: int = Query(ESL_PAGE_DEFAULT, ge=1, le=ESL_PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    PERF-2B: stránkovaný seznam ESL — `{items, total, limit, offset}` (konvence notifikací / events
    page). Dřív vracel CELÝ seznam tenantu (4k ESL = 3 MB) a frontend ho stahoval každých 10 s.

    Všechny filtry i store-scope běží v SQL PŘED stránkováním a stejný dotaz počítá `total`
    (store-scoped role tedy vidí/počítají jen svá zařízení). Filtry: `store_id`, `status_filter`,
    `sync_status`, `pending_update`, `assigned` (true = s produktem / false = volná),
    `product_id`, `hardware_id` (PŘESNÁ shoda — scanner, unikátní index), `q` (hardware ID,
    název nebo EAN produktu obsahuje). Řazení jen z allowlistu (`sort`, prefix `-` = sestupně),
    vždy s tie-breakerem `id` → deterministické stránky. Položky nesou souhrn přiřazeného produktu
    (`product_name`, `product_ean`) z jednoho outer joinu (tenant-bezpečného).

    `pending_update=true` (dashboard karta "Čekající aktualizace"): jen zařízení s alespoň jednou
    genuinně pending ESLUpdateJobItem (QUEUED/PROCESSING/RETRYING) — záměrně NE device.sync_status
    (OUT_OF_SYNC je legitimní mezistav i u úspěšně doručeného příkazu).

    8A-2B-9: `display_sync_state`, `backoff=true` (operace čeká na další pokus) a `unreachable=true` (gateway
    zařízení je OFFLINE) používají TYTÉŽ podmínky, které sčítá store_operational_summary
    (`store_summary_service.DEVICE_COUNTERS`) — číslo v souhrnu prodejny = `total` tohoto seznamu se stejným
    filtrem. `with_waiting=true` doplní k položkám `waiting_operation` (proč a do kdy zařízení čeká) jedním
    dotazem pro celou stránku.
    """
    query = (
        db.query(ESLDevice)
        .outerjoin(Product, _PRODUCT_SUMMARY_JOIN)
        .filter(ESLDevice.tenant_id == current.tenant_id)
    )
    query = _store_scope_read_filter(query, current)
    if store_id:
        query = query.filter(ESLDevice.store_id == store_id)
    if status_filter:
        query = query.filter(ESLDevice.status == ESLStatus(status_filter))
    if sync_status:
        query = query.filter(ESLDevice.sync_status == SyncStatus(sync_status))
    if assigned is not None:
        query = query.filter(
            ESLDevice.assigned_product_id.isnot(None) if assigned else ESLDevice.assigned_product_id.is_(None)
        )
    if product_id:
        query = query.filter(ESLDevice.assigned_product_id == product_id)
    if hardware_id:
        query = query.filter(ESLDevice.hardware_id == hardware_id.strip())
    if q and q.strip():
        like = f"%{_escape_like(q.strip())}%"
        query = query.filter(or_(
            ESLDevice.hardware_id.ilike(like, escape="\\"),
            Product.name.ilike(like, escape="\\"),
            Product.ean.ilike(like, escape="\\"),
        ))
    if pending_update:
        pending_device_ids = get_pending_update_device_query(db, tenant_id=current.tenant_id)
        query = query.filter(ESLDevice.id.in_(pending_device_ids))
    if display_sync_state:
        query = query.filter(ESLDevice.display_sync_state == display_sync_state)
    if backoff:
        query = query.filter(store_summary_service.device_condition("device_backoff"))
    if unreachable:
        query = query.filter(store_summary_service.device_condition("device_unreachable"))
    if compliance_issue:
        # 8A-2B-11B: výjimka zákonných náležitostí cenovky — táž podmínka, kterou sčítá čítač souhrnu prodejny.
        query = query.filter(store_summary_service.device_condition(
            store_summary_service.COMPLIANCE_COUNTERS[compliance_issue]))
    if attention:
        # 8A-2B-9B („Co čeká a proč“): displej neukazuje potvrzený cílový obsah — čeká na doručení, na potvrzení,
        # liší se, nebo obsah nejde doručit / vykreslit. Důvod nese `waiting_operation` a `last_error`.
        query = query.filter(ESLDevice.display_sync_state.in_(ATTENTION_STATES))

    total = query.with_entities(func.count(ESLDevice.id)).scalar() or 0
    column = _SORT_COLUMNS[sort.lstrip("-")]
    ordering = (column.desc(), ESLDevice.id.desc()) if sort.startswith("-") else (column.asc(), ESLDevice.id.asc())
    rows = (
        query.with_entities(ESLDevice, Product.name, Product.ean)
        .order_by(*ordering)
        .offset(offset)
        .limit(limit)
        .all()
    )
    items = [_device_out(d, product_name=name, product_ean=ean) for d, name, ean in rows]
    if with_waiting and items:
        waiting = _waiting_operations(db, [d.id for d, _name, _ean in rows])
        for item in items:
            item.waiting_operation = waiting.get(item.id)
    return ESLDevicePage(items=items, total=total, limit=limit, offset=offset)


_WAITING_VISIBLE = (OperationStatus.RETRY_WAIT.value, OperationStatus.WAITING_CONNECTIVITY.value)


def _waiting_operations(db: Session, device_ids: list) -> dict:
    """8A-2B-9: {device_id: čekající operace} pro zařízení JEDNÉ stránky — jeden dotaz. Když jich zařízení má víc
    (obsah + příkaz operátora), vrací se ta s nejbližším termínem; zaparkovaná bez termínu až po nich."""
    rows = (
        db.query(HardwareOperation)
        .filter(HardwareOperation.device_id.in_(device_ids), HardwareOperation.status.in_(_WAITING_VISIBLE))
        .order_by(HardwareOperation.next_attempt_at.asc().nulls_last(), HardwareOperation.created_at.asc())
        .all()
    )
    out: dict = {}
    for op in rows:
        normalized = normalized_failure_of(op.failure_class, op.failure_code, status=op.status)
        out.setdefault(str(op.device_id), {
            "id": str(op.id), "kind": op.kind, "status": op.status,
            "normalized_failure": normalized.value if normalized is not None else None,
            "failure_code": op.failure_code,
            "next_attempt_at": op.next_attempt_at.isoformat() if op.next_attempt_at else None,
            "attempt_count": op.attempt_count, "max_attempts": op.max_attempts,
        })
    return out


@router.post("", response_model=ESLDeviceOut, status_code=201)
def create_device(
    payload: ESLDeviceCreate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_UPDATE)),
):
    store_uuid = payload.store_id
    if store_uuid is not None:
        # 8A-1B: prodejna se MUSÍ načíst tenant-scoped PŘED insertem (stejně jako
        # locations.py::create_department) — FK `esl_devices.store_id` kontroluje jen existenci
        # ID, ne vlastnictví tenantem. Dřív cizí-tenant store_id prošel (201, device.tenant_id !=
        # store.tenant_id) a neexistující spadl na FK IntegrityError, mylně hlášený jako 409
        # duplicitní hardware_id. Cizí tenant i neexistující = stejné 404 (žádný existence oracle).
        store_in_tenant = db.query(Store.id).filter(Store.tenant_id == current.tenant_id, Store.id == store_uuid).first()
        if store_in_tenant is None:
            raise HTTPException(status_code=404, detail="Prodejna nenalezena")
        # Object-level access (spec bod A5): STORE_MANAGER/STORE_OPERATOR smí
        # zakládat ESL jen do prodejny, kterou mají přiřazenou (require_store_access,
        # viz app/core/deps.py — dřív definované, ale nikde v routách nepoužité).
        require_store_access(store_uuid, current, db)
    elif current.role_name not in ("SUPER_ADMIN", "TENANT_ADMIN"):
        # Store-scope mezera (nalezena při manuální QA STORE_MANAGER účtu bez
        # user_stores): vynechání store_id v requestu obcházelo require_store_access
        # úplně, protože se volalo jen `if store_uuid is not None`. Zařízení tak šlo
        # založit s store_id=NULL i bez JAKÉHOKOLIV přiřazení k prodejně — a takové
        # zařízení pak zůstává mimo store-scope i na ostatních endpointech (`if
        # d.store_id is not None`). STORE_MANAGER/STORE_OPERATOR (stejná množina
        # rolí, kterou require_store_access výše nebypassuje) proto MUSÍ store_id
        # uvést; SUPER_ADMIN/TENANT_ADMIN beze změny mohou zakládat i bez prodejny.
        raise HTTPException(status_code=403, detail="Musíte zadat prodejnu, do které zařízení patří")
    # 8A-1: adapter_type se ověří PŘED jakoukoliv persistencí. Dřív se get_adapter() volal až
    # po db.commit() — neznámý adapter_type skončil 500 a v DB zůstalo osiřelé zařízení (bez
    # ESL_CREATED auditu, blokující hardware_id). get_adapter() je čistý lookup v registry
    # (adaptéry jsou instance vytvořené při importu), žádná hardware operace; tu dělá až PROVISION níže.
    try:
        get_adapter_v2(payload.adapter_type)
    except ValueError:
        raise HTTPException(status_code=422, detail="Nepodporovaný adapter_type") from None
    device = ESLDevice(
        tenant_id=current.tenant_id, hardware_id=payload.hardware_id, manufacturer=payload.manufacturer,
        model=payload.model, adapter_type=payload.adapter_type, display_width=payload.display_width,
        display_height=payload.display_height, display_colors=payload.display_colors,
        capabilities=payload.capabilities, store_id=store_uuid,
    )
    # 8A-2B-3: simulované zařízení dostane connection (a gateway prodejny) ve STEJNÉ transakci jako
    # samotný řádek — nikdy nevznikne zařízení napůl navázané. Topologie je interní, klient ji neposílá.
    attach_device(db, device)
    try:
        # 8A-2B-6: zařízení (lifecycle PROVISIONING) + trvalá PROVISION operace vznikají ATOMICKY.
        # V této transakci se adaptér nevolá; selže-li commit, nevznikne nic a žádné I/O nenastane.
        operation = begin_provisioning(db, device, created_by=current.user.id)
        db.commit()
    except IntegrityError:
        # hardware_id je DB-unikátní napříč celou instalací (app/models/esl.py).
        # Bez tohoto odchytu skončil duplicitní hardware_id nekontrolovaným 500
        # (SQLAlchemy UniqueViolation) — spec bod 24 explicitně žádá kontrolovanou
        # API chybu. 409 Conflict, ne 400 — jde o kolizi s existujícím stavem
        # (existujícím zařízením), ne o neplatný vstup samotný.
        db.rollback()
        raise HTTPException(status_code=409, detail="Zařízení s tímto hardware_id už existuje")

    # AŽ PO commitu: synchronního providera (simulátor) obslouží stejný executor jako Celery hned
    # tady, I/O mimo transakci; asynchronní provider dokončí provisioning později a zařízení se vrací
    # jako PROVISIONING. Selhání provisioningu zařízení nemaže — zůstává PROVISIONING_FAILED s historií.
    hw_ops.execute_or_enqueue(db, operation, device, actor_user_id=current.user.id)
    db.refresh(device)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.ESL_CREATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="ESLDevice", entity_id=str(device.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
    )
    return _device_out(device)


@router.get("/{device_id}", response_model=ESLDeviceOut)
def get_device(device_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_read_access(d, current)
    out = _device_out(d)
    # SEC-SIM-1: server-side rozhodnutí pro UI (stejná politika jako simulator endpointy);
    # v production vždy False — UI simulator controls ani náhled nezobrazí.
    out.can_simulate = can_simulate(current, d)
    out.simulator_available = simulator_view_available(current, d)
    _fill_assignment_summary(db, d, out)
    return out


ATTENTION_STATES = ("FAILED", "DRIFT", "PENDING", "UNCONFIRMED")
_PREVIEW_CACHE_CONTROL = "private, max-age=0, must-revalidate"


@router.get("/{device_id}/preview")
def get_device_preview(
    device_id: uuid.UUID, request: Request, variant: str = Query("canonical", pattern="^(canonical|panel)$"),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    8A-2B-10: náhled AKTUÁLNÍHO desired obsahu cenovky z ArtifactStore (PNG). `variant=canonical` = RGB
    render, `variant=panel` = obraz v paletě a orientaci panelu. Tenant-scoped; cizí tenant i zařízení
    mimo store scope vrací stejné 404 (žádný oracle). `ETag` = content_hash artefaktu, `If-None-Match`
    vrací 304 bez těla; `Cache-Control: private, max-age=0, must-revalidate` (obsah se mění s cenou).
    """
    not_found = HTTPException(status_code=404, detail="Náhled není k dispozici")
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    scope = get_store_scope_ids(current)
    if d is None or (scope is not None and (d.store_id is None or d.store_id not in scope)):
        raise not_found
    canonical_id = None
    if d.desired_fingerprint is not None:
        canonical_id = db.execute(
            select(HardwareOperation.canonical_artifact_id)
            .where(HardwareOperation.tenant_id == d.tenant_id, HardwareOperation.device_id == d.id,
                   HardwareOperation.kind == "SET_DISPLAY", HardwareOperation.canonical_artifact_id.isnot(None),
                   HardwareOperation.desired_fingerprint == d.desired_fingerprint)
            .order_by(HardwareOperation.created_at.desc()).limit(1)
        ).scalar()
        if canonical_id is None:
            # 8A-2B-11: v prodejně mimo LIVE desired obsah existuje bez hardware operace — odkaz na jeho
            # kanonický artefakt nese render zařízení.
            canonical_id = db.execute(
                select(ESLRender.canonical_artifact_id)
                .join(RenderedArtifact, RenderedArtifact.id == ESLRender.canonical_artifact_id)
                .where(ESLRender.tenant_id == d.tenant_id, ESLRender.esl_device_id == d.id,
                       RenderedArtifact.tenant_id == d.tenant_id, RenderedArtifact.kind == "CANONICAL",
                       RenderedArtifact.content_fingerprint == d.desired_fingerprint)
                .order_by(ESLRender.created_at.desc()).limit(1)
            ).scalar()
    found = artifact_service.load_sibling(db, d.tenant_id, canonical_id, variant.upper()) if canonical_id else None
    if found is not None:
        content_hash, data = found[0].content_hash, found[1]
    elif canonical_id and variant == "panel":
        # 8A-2B-9B: PANEL se ukládá jen pro encodery, které ho potřebují; náhled ho jinak spočítá z kanonického.
        computed = artifact_service.panel_preview(db, d.tenant_id, canonical_id)
        if computed is None:
            raise not_found
        content_hash, data = computed
    else:
        raise not_found
    headers = {"ETag": f'"{content_hash}"', "Cache-Control": _PREVIEW_CACHE_CONTROL,
               "X-Artifact-Kind": variant.upper(), "X-Content-Type-Options": "nosniff"}
    candidates = {tag.strip().removeprefix("W/").strip('"') for tag in request.headers.get("if-none-match", "").split(",")}
    if content_hash in candidates:
        return Response(status_code=304, headers=headers)
    return Response(content=data, media_type="image/png", headers=headers)


def _fill_assignment_summary(db: Session, d: ESLDevice, out: ESLDeviceOut) -> None:
    """E2E-2: read-only jména prodejny/produktu a cesta lokace pro detail (vše v tenantu zařízení)."""
    if d.store_id is not None:
        store = db.query(Store).filter(Store.tenant_id == d.tenant_id, Store.id == d.store_id).first()
        out.store_name = store.name if store else None
    if d.assigned_product_id is not None:
        product = db.query(Product).filter(Product.tenant_id == d.tenant_id, Product.id == d.assigned_product_id).first()
        out.product_name = product.name if product else None
    if d.shelf_position_id is not None:
        out.shelf_position_id = str(d.shelf_position_id)
        row = (
            db.query(Department.name, Aisle.name, Shelf.name, ShelfPosition.label)
            .join(Aisle, Aisle.department_id == Department.id)
            .join(Shelf, Shelf.aisle_id == Aisle.id)
            .join(ShelfPosition, ShelfPosition.shelf_id == Shelf.id)
            .filter(ShelfPosition.tenant_id == d.tenant_id, ShelfPosition.id == d.shelf_position_id)
            .first()
        )
        out.location_path = " / ".join(row) if row else None
    out.template_mode = "FIXED" if d.assigned_template_id is not None else "AUTO"
    last = (
        db.query(ESLTemplate.name, ESLTemplate.role, ESLTemplateVersion.version)
        .join(ESLTemplateVersion, ESLTemplateVersion.template_id == ESLTemplate.id)
        .join(ESLRender, ESLRender.template_version_id == ESLTemplateVersion.id)
        .filter(ESLRender.tenant_id == d.tenant_id, ESLRender.esl_device_id == d.id)
        .order_by(ESLRender.created_at.desc())
        .first()
    )
    if last is not None:
        out.render_template_name, out.render_template_role, out.render_template_version = last


@router.get("/{device_id}/timeline")
def get_device_timeline(
    device_id: uuid.UUID, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0),  # SEC-PROD-4
    source: str | None = None, type: str | None = None, severity: str | None = None,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    Device history / troubleshooting timeline — sloučené SystemEvent +
    AuditLog pro JEDNO zařízení, nejnovější první (viz app/services/timeline_service.py
    pro plné zdůvodnění, proč žádný nový audit model/migrace nebyl potřeba).

    Tenant isolation je STEJNÁ jako u `GET /{device_id}` výše: zařízení se
    nejdřív vyhledá se scope na `current.tenant_id`, a pokud neexistuje (ani
    kdyby existovalo pro jiný tenant), vrátí se 404 dřív, než se vůbec sáhne
    na SystemEvent/AuditLog — request pro `device_id` jiného tenantu tedy
    nikdy nezíská žádná data, ani prázdnou timeline (to by mátlo, jestli
    zařízení neexistuje, nebo jen nemá historii).

    `source` filtr přijímá `SYSTEM_EVENT` nebo `AUDIT_LOG`; `type` je přesný
    `event_type`/`action` (např. `LOW_BATTERY`, `ESL_UPDATE_FAILED`); `severity`
    je `INFO`/`WARNING`/`CRITICAL`. Všechny tři jsou volitelné a kombinovatelné.
    """
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_read_access(d, current)

    if source is not None and source not in (SOURCE_SYSTEM_EVENT, SOURCE_AUDIT_LOG):
        raise HTTPException(status_code=400, detail=f"Neplatný source filtr: {source}")

    return build_device_timeline(
        db, tenant_id=current.tenant_id, device_id=d.id,
        limit=limit, offset=offset, source=source, type_filter=type, severity=severity,
    )


@router.post("/{device_id}/assign", response_model=ESLDeviceOut)
def assign_device(
    device_id: uuid.UUID, payload: ESLAssignRequest, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_ASSIGN)),
):
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_write_access(d, current, db)
    product = db.query(Product).filter(Product.tenant_id == current.tenant_id, Product.id == uuid.UUID(payload.product_id)).first()
    if not product:
        raise HTTPException(status_code=404, detail="Produkt nenalezen")

    if payload.template_id is not None:
        # template_id dřív šel zapsat bez JAKÉKOLIV validace — FK zaručuje jen existenci
        # šablony NĚKDE, ne shodu tenantu, takže šlo přiřadit šablonu jiného tenantu.
        # Dohledává se PŘES TENANT: neexistující i cizí šablona dávají stejnou 404
        # (nic se neprozradí o existenci šablony v jiném tenantu). Validace probíhá
        # PŘED jakoukoli změnou zařízení.
        template = (
            db.query(ESLTemplate)
            .filter(ESLTemplate.tenant_id == current.tenant_id, ESLTemplate.id == payload.template_id)
            .first()
        )
        if not template:
            raise HTTPException(status_code=404, detail="Šablona nenalezena")
        if not template.is_active:
            raise HTTPException(status_code=400, detail="Šablona není aktivní")

    if payload.shelf_position_id:
        # shelf_position_id dřív šel zapsat bez JAKÉKOLIV validace (jen parsing
        # UUID) — cizí-store pozice (i v rámci stejného tenantu) tak mohla být
        # přiřazena k zařízení jiné prodejny, což by store isolation obešlo
        # nepřímo. Store vlastníka pozice se dohledá stejným řetězcem
        # Department -> Aisle -> Shelf -> ShelfPosition, jaký už používá
        # app/api/routes/locations.py (_shelf_store_id), jen o úroveň hlouběji.
        shelf_position_uuid = uuid.UUID(payload.shelf_position_id)
        position_store_row = (
            db.query(Department.store_id)
            .join(Aisle, Aisle.department_id == Department.id)
            .join(Shelf, Shelf.aisle_id == Aisle.id)
            .join(ShelfPosition, ShelfPosition.shelf_id == Shelf.id)
            .filter(ShelfPosition.tenant_id == current.tenant_id, ShelfPosition.id == shelf_position_uuid)
            .first()
        )
        if position_store_row is None:
            raise HTTPException(status_code=400, detail="Pozice na regálu neexistuje v tomto tenantu")
        if d.store_id is None or position_store_row[0] != d.store_id:
            raise HTTPException(status_code=400, detail="Pozice na regálu nepatří do prodejny tohoto zařízení")
        d.shelf_position_id = shelf_position_uuid

    d.assigned_product_id = product.id
    if payload.template_id is not None:
        d.assigned_template_id = payload.template_id   # ověřeno výše (tenant + is_active)
    d.desired_price = float(product.base_price)

    db.add(ESLAssignment(
        tenant_id=current.tenant_id, esl_device_id=d.id, product_id=product.id,
        template_id=d.assigned_template_id,
    ))
    db.commit()
    db.refresh(d)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.ESL_ASSIGNED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="ESLDevice", entity_id=str(d.id), store_id=d.store_id, source="MANUAL",
        ip_address=request.client.host if request.client else None, new_value={"product_id": str(product.id)},
    )

    # Po přiřazení ihned vytvoř a zpracuj update job (spec bod 17).
    job = create_update_job(db, tenant_id=current.tenant_id, device_ids=[d.id], requested_by=current.user.id, reason="ASSIGNMENT")
    process_update_job(db, job, user_id=current.user.id)
    db.refresh(d)
    return _device_out(d)


@router.post("/{device_id}/update", response_model=ESLDeviceOut)
def update_device(
    device_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_UPDATE)),
):
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_write_access(d, current, db)
    # 8A-2B-11: ruční aktualizace je příkaz operátora směrem k hardware — mimo LIVE 409 STORE_MODE_*.
    store_mode_lookup.ensure_live(db, d.store_id)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.ESL_UPDATE_REQUESTED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="ESLDevice", entity_id=str(d.id), store_id=d.store_id, source="MANUAL",
        ip_address=request.client.host if request.client else None,
    )
    job = create_update_job(db, tenant_id=current.tenant_id, device_ids=[d.id], requested_by=current.user.id, reason="MANUAL")
    process_update_job(db, job, user_id=current.user.id)
    db.refresh(d)
    return _device_out(d)


@router.post("/{device_id}/identify")
def identify_device(
    device_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_UPDATE)),
):
    """
    Vizuálně odliší zařízení (blikání/LED) pro fyzické dohledání na regálu.
    Deleguje na adapter.identify() (viz app/adapters/esl/base.py) — bez
    ohledu na konkrétní hardware. Chybělo zde dřív, i když frontend a
    adapter interface na tuto operaci už počítaly.

    RBAC audit (A3): dřív bez jakéhokoli permission checku (jen přihlášení) —
    VIEWER tak mohl fyzicky rozblikat zařízení na prodejně. Doplněno
    require_permission(ESL_UPDATE), stejně jako u ostatních akcí nad zařízením.
    """
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_write_access(d, current, db)
    # 8A-2B-6: IDENTIFY je trvalý PŘÍKAZ — operace + audit (kdo a co vědomě vyžádal) se commitnou
    # dřív, než se osloví hardware. Dva požadavky = dvě operace (příkazy se neslučují). Příkaz má
    # termín (operations.IDENTIFY_DEADLINE_SECONDS): po něm se neodešle a skončí EXPIRED.
    operation = hw_ops.create_operation(db, d, HardwareOperationKind.IDENTIFY, created_by=current.user.id)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.ESL_UPDATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="ESLDevice", entity_id=str(d.id), store_id=d.store_id, source="MANUAL",
        ip_address=request.client.host if request.client else None, commit=False,
        details={"operation": "IDENTIFY_REQUESTED", "hardware_operation_id": str(operation.id)},
    )
    operation_id = operation.id
    db.commit()
    run = hw_ops.execute_or_enqueue(db, operation, d, actor_user_id=current.user.id)
    if run is None:  # asynchronní provider: příkaz čeká ve frontě
        return {"success": True, "message": "Příkaz zařazen k provedení", "error_code": None,
                "operation_id": str(operation_id), "status": OperationStatus.QUEUED.value}
    succeeded = run.status in (OperationStatus.CONFIRMED.value, OperationStatus.ACCEPTED.value)
    return {"success": succeeded, "message": run.message, "error_code": None if succeeded else run.error_code,
            "operation_id": str(operation_id), "status": run.status}


@router.post("/{device_id}/refresh-status", response_model=ESLDeviceOut)
def refresh_device_status(
    device_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_UPDATE)),
):
    """
    Vynutí nezávislý readback stavu zařízení (viz confirm_device_state): zapíše potvrzený otisk
    obsahu a z něj display_sync_state + kompatibilní sync_status/actual_price. Readback ceny se
    nevyžaduje.

    RBAC audit (A3): dřív bez permission checku — doplněno require_permission(ESL_UPDATE).
    """
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_write_access(d, current, db)
    # 8A-2B-6: ruční ověření je trvalá VERIFY operace — jeden dotaz na hardware MIMO transakci, výsledek
    # se zapíše pod řádkovým zámkem zařízení proti AKTUÁLNÍMU desired obsahu (8A-2B-5). Nikdy
    # nezakládá SET_DISPLAY. Periodický poll operace nezakládá (je to pozorování, ne příkaz).
    operation = hw_ops.create_operation(db, d, HardwareOperationKind.VERIFY, created_by=current.user.id)
    operation_id = operation.id
    db.commit()
    hw_ops.run_operation(db, operation_id, actor_user_id=current.user.id)
    settle_job_statuses(db)
    db.refresh(d)
    return _device_out(d)


# SEC-SIM-1: simulator endpointy (GET /{id}/simulator, simulate-*) přesunuty do
# app/api/routes/esl_simulator.py — registrují se jen v development/test/e2e a
# vynucují tenant + ESL_UPDATE + store scope + simulator adapter (simulator_access.py).


@router.get("/search/lookup", response_model=list[ESLDeviceOut])
def search_devices(
    q: str, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    Vyhledání ESL podle EAN produktu, názvu produktu, ESL hardware ID nebo prodejny
    (spec bod 42 — pracovník musí umět najít konkrétní ESL bez znalosti UUID).
    """
    like = f"%{q}%"
    query = (
        db.query(ESLDevice, Product.name, Product.ean)
        # PERF-2B: join i přes tenant (produkt jiného tenantu se nepřipojí) + souhrn produktu
        # v odpovědi — assign stránka už nedělá GET /api/products/{id} pro nalezené zařízení.
        .outerjoin(Product, _PRODUCT_SUMMARY_JOIN)
        .filter(ESLDevice.tenant_id == current.tenant_id)
        .filter(
            (ESLDevice.hardware_id.ilike(like)) |
            (Product.ean.ilike(like)) |
            (Product.name.ilike(like))
        )
    )
    query = _store_scope_read_filter(query, current)
    return [_device_out(d, product_name=name, product_ean=ean) for d, name, ean in query.limit(50).all()]


@router.post("/{device_id}/unassign", response_model=ESLDeviceOut)
def unassign_device(
    device_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_ASSIGN)),
):
    """Odpojení produktu od ESL — auditováno stejně jako přiřazení (spec bod 17, 20)."""
    d = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    _require_device_write_access(d, current, db)

    previous_product_id = d.assigned_product_id
    open_assignment = (
        db.query(ESLAssignment)
        .filter(ESLAssignment.esl_device_id == d.id, ESLAssignment.unassigned_at.is_(None))
        .order_by(ESLAssignment.created_at.desc())
        .first()
    )
    if open_assignment:
        open_assignment.unassigned_at = datetime.now(timezone.utc)

    d.assigned_product_id = None
    d.assigned_template_id = None
    d.desired_price = None
    db.commit()
    db.refresh(d)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.ESL_UNASSIGNED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="ESLDevice", entity_id=str(d.id), store_id=d.store_id, source="MANUAL",
        ip_address=request.client.host if request.client else None,
        old_value={"product_id": str(previous_product_id) if previous_product_id else None},
    )
    return _device_out(d)


# ---- Job queue ----

@router.get("/jobs/{job_id}")
def get_job(job_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """
    Store-scope pro čtení (spec bod 10 — dřív tenant_id bez store omezení):
    jeden ESLUpdateJob může obsahovat items napříč VÍCE prodejnami (např.
    hromadná cenová propagace spuštěná adminem, viz
    esl_update_service.propagate_price_change_to_assigned_devices). Job
    samotný (status/reason/timestamps) zůstává viditelný podle tenant_id
    beze změny, ale položky (esl_device_id, per-item stav/chyba) se filtrují
    stejnou politikou jako GET /api/esl — STORE_MANAGER/STORE_OPERATOR vidí
    jen items zařízení ve svých prodejnách, stejně jako by cizí-store
    zařízení nebylo v `GET /api/esl` listu.
    """
    job = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == current.tenant_id, ESLUpdateJob.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job nenalezen")
    items_q = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)
    allowed_store_ids = get_store_scope_ids(current)
    if allowed_store_ids is not None:
        items_q = items_q.join(ESLDevice, ESLDevice.id == ESLUpdateJobItem.esl_device_id).filter(
            ESLDevice.store_id.in_(allowed_store_ids)
        )
    items = items_q.all()
    return {
        "id": str(job.id), "status": job.status.value, "reason": job.reason,
        "requested_at": job.requested_at.isoformat(), "completed_at": job.completed_at.isoformat() if job.completed_at else None,
        "items": [
            {"id": str(i.id), "esl_device_id": str(i.esl_device_id), "status": i.status.value,
             "attempts": i.attempts, "last_error": i.last_error} for i in items
        ],
    }


@router.post("/jobs/{job_id}/items/{item_id}/retry")
def retry_item(
    job_id: uuid.UUID, item_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.ESL_UPDATE)),
):
    item = db.query(ESLUpdateJobItem).filter(
        ESLUpdateJobItem.tenant_id == current.tenant_id, ESLUpdateJobItem.id == item_id, ESLUpdateJobItem.job_id == job_id
    ).first()
    if not item:
        raise HTTPException(status_code=404, detail="Položka jobu nenalezena")
    device = db.query(ESLDevice).filter(ESLDevice.id == item.esl_device_id).first()
    if device is None or device.tenant_id != current.tenant_id:
        raise HTTPException(status_code=404, detail="Položka jobu nenalezena")
    _require_device_write_access(device, current, db)
    store_mode_lookup.ensure_live(db, device.store_id)   # 8A-2B-11: příkaz operátora — mimo LIVE 409
    item = retry_job_item(db, item, user_id=current.user.id)
    return {"id": str(item.id), "status": item.status.value, "attempts": item.attempts, "last_error": item.last_error}


# ---- Templates ----

@router.get("/templates/list")
def list_templates(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """
    PROMO-3A6A: rozšířeno o `role`/`is_active`/`has_published_version` —
    frontend Campaign template picker (budoucí fáze) potřebuje rozlišit
    BASIC/PROMO/CUSTOM a jestli je šablona vůbec použitelná (aktivní +
    alespoň jedna publikovaná verze), stejná sémantika jako
    `_resolve_campaign_template_version`/`select_template_version`
    (esl_update_service.py) — jen METADATA pro výběr v UI, žádná nová
    business logika. PŮVODNÍ čtyři pole (`id`, `name`, `display_width`,
    `display_height`) beze změny — čistě ADITIVNÍ rozšíření, existující
    konzument (frontend/src/app/templates/page.tsx) čte jen ta, zbytek
    ignoruje.
    """
    templates = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == current.tenant_id).all()

    published_template_ids: set[uuid.UUID] = set()
    if templates:
        published_template_ids = {
            row.template_id
            for row in db.query(ESLTemplateVersion.template_id)
            .filter(
                ESLTemplateVersion.template_id.in_([t.id for t in templates]),
                ESLTemplateVersion.is_published.is_(True),
            )
            .distinct()
            .all()
        }

    return [
        {
            "id": str(t.id), "name": t.name, "display_width": t.display_width, "display_height": t.display_height,
            "role": t.role, "is_active": t.is_active, "has_published_version": t.id in published_template_ids,
        }
        for t in templates
    ]


@router.get("/templates/{template_id}")
def get_template(template_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """
    Detail šablony pro editor: metadata + elements verze, kterou má editor otevřít.

    Kontrakt výběru verze (stejné pravidlo jako render/update pipeline, viz
    esl_update_service.py): nejvyšší PUBLIKOVANÁ verze; pokud žádná publikovaná
    není, nejvyšší existující verze (koncept); pokud šablona nemá žádnou verzi,
    `version`/`is_published` = null a `elements` = [].

    Šablona jiného tenantu se chová stejně jako neexistující (404), stejně jako
    u POST /templates/{id}/versions.
    """
    t = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == current.tenant_id, ESLTemplate.id == template_id).first()
    if not t:
        raise HTTPException(status_code=404, detail="Šablona nenalezena")

    base = db.query(ESLTemplateVersion).filter(
        ESLTemplateVersion.tenant_id == current.tenant_id, ESLTemplateVersion.template_id == t.id,
    )
    version = (
        base.filter(ESLTemplateVersion.is_published == True)  # noqa: E712
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    ) or base.order_by(ESLTemplateVersion.version.desc()).first()

    return {
        "id": str(t.id),
        "name": t.name,
        "display_width": t.display_width,
        "display_height": t.display_height,
        "version": version.version if version else None,
        "is_published": version.is_published if version else None,
        "elements": list(version.elements or []) if version else [],
    }


@router.post("/templates", status_code=201)
def create_template(
    payload: ESLTemplateCreate, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.TEMPLATE_WRITE)),
):
    t = ESLTemplate(tenant_id=current.tenant_id, name=payload.name, display_width=payload.display_width, display_height=payload.display_height)
    db.add(t)
    db.commit()
    db.refresh(t)
    write_audit_log(db, tenant_id=current.tenant_id, action=AuditAction.TEMPLATE_CREATED, user_id=current.user.id,
                     entity_type="ESLTemplate", entity_id=str(t.id), source="MANUAL")
    return {"id": str(t.id), "name": t.name}


@router.post("/templates/{template_id}/versions", status_code=201)
def create_template_version(
    template_id: uuid.UUID, payload: ESLTemplateVersionCreate, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.TEMPLATE_WRITE)),
):
    t = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == current.tenant_id, ESLTemplate.id == template_id).first()
    if not t:
        raise HTTPException(status_code=404, detail="Šablona nenalezena")

    last = (
        db.query(ESLTemplateVersion)
        .filter(ESLTemplateVersion.template_id == t.id)
        .order_by(ESLTemplateVersion.version.desc())
        .first()
    )
    next_version = (last.version + 1) if last else 1

    if payload.publish:
        db.query(ESLTemplateVersion).filter(ESLTemplateVersion.template_id == t.id).update({"is_published": False})

    version = ESLTemplateVersion(
        tenant_id=current.tenant_id, template_id=t.id, version=next_version,
        elements=[e.model_dump() for e in payload.elements], is_published=payload.publish,
    )
    db.add(version)
    db.commit()
    db.refresh(version)

    write_audit_log(db, tenant_id=current.tenant_id, action=AuditAction.TEMPLATE_UPDATED, user_id=current.user.id,
                     entity_type="ESLTemplate", entity_id=str(t.id), source="MANUAL",
                     new_value={"version": next_version, "published": payload.publish})
    return {"id": str(version.id), "version": version.version, "is_published": version.is_published}
