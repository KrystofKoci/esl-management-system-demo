"""
8A-2B-10 — render pipeline a deduplikované artefakty.
RENDER_KEY · ČISTÁ FUNKCE · PANEL · ENCODERY · ARTIFACT STORE (dedupe, souběh, tenant) · HOT PATH (render mimo
transakci, počet renderů) · CHYBOVÉ CESTY · KOMPATIBILITA OTISKU · GC · NÁHLED + RBAC · PŘÍPRAVA Z REVIEW 2B-9
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b10_render_pipeline.py -v`
Golden katalog je v tests/test_8a2b10_golden_catalog.py.
"""
import ast
import dataclasses
import hashlib
import io
import subprocess
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import event, select, text

import render_catalog as catalog
from app.adapters.esl.encoders import MinewEncoder, SimulatorEncoder
from app.adapters.esl.minew import MinewAdapter
from app.adapters.esl.simulator import SimulatorAdapter
from app.db.session import SessionLocal, engine
from app.hardware.content_fingerprint import content_fingerprint
from app.hardware.contracts import EncodedPayload
from app.hardware.encoding import EncoderInput, EncoderNotSupported, WireEncoder, encoder_for
from app.hardware.registry import _ADAPTERS, get_adapter_v2, register_adapter
from app.main import app
from app.models.audit import AuditLog, SystemEvent
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLRender, ESLUpdateJobItem, JobStatus, TemplateRole
from app.models.hardware import ESLDeviceModel, Gateway
from app.models.hardware_operation import HardwareOperation
from app.models.rendered_artifact import RenderedArtifact
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.models.tenant import Tenant
from app.render import model as render_model
from app.render.model import (
    RenderElement, RenderError, RenderInput, RenderProfile, canonical_json, canonical_payload, palette_code, render_key,
)
from app.render.panel import to_panel
from app.render.pipeline import render_artifacts
from app.services import artifact_service, render_profile, store_mode_lookup, store_summary_service
from app.services import hardware_operation_service as hw_ops
from app.services.esl_update_service import create_update_job, prepare_display_update, process_job_item
from app.services.render_service import build_render_input, render_template
from test_8a2b5_display_state import _update, world  # noqa: F401 — sdílená fixtura a pomocníci
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
_APP = Path(__file__).resolve().parents[1] / "app"
_CLOSE_OPEN_OPERATIONS = (
    "UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL, "
    "lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL "
    "WHERE status NOT IN ('CONFIRMED', 'FAILED', 'CANCELLED', 'SUPERSEDED', 'EXPIRED')"
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class SqlLog:
    """SQL příkazy v bloku `with` (celý engine, všechna spojení)."""

    def __init__(self):
        self.statements = []

    def _before(self, _conn, _cursor, statement, _parameters, _context, _executemany):
        self.statements.append(statement)

    def __enter__(self):
        event.listen(engine, "before_cursor_execute", self._before)
        return self

    def __exit__(self, *_exc):
        event.remove(engine, "before_cursor_execute", self._before)

    def touching(self, table: str) -> list[str]:
        return [statement for statement in self.statements if table in statement]


@pytest.fixture(autouse=True)
def _fresh_render_state():
    """Každý test začíná s prázdnou pamětí procesu (cache artefaktů, profily modelů) a čistými čítači."""
    artifact_service.forget()
    artifact_service.STATS.reset()
    render_profile.forget_models()
    with SessionLocal() as session:
        session.execute(text(_CLOSE_OPEN_OPERATIONS))
        session.commit()
    yield
    artifact_service.forget()


def _artifacts(db, tenant_id, key: str | None = None) -> list[RenderedArtifact]:
    query = db.query(RenderedArtifact).filter(RenderedArtifact.tenant_id == tenant_id).populate_existing()
    if key is not None:
        query = query.filter(RenderedArtifact.render_key == key)
    return query.order_by(RenderedArtifact.kind).all()


def _input(**changes) -> RenderInput:
    return dataclasses.replace(catalog.build("price_cs", "BW"), **changes)


def _op(db, operation_id) -> HardwareOperation:
    return db.query(HardwareOperation).filter(HardwareOperation.id == operation_id).populate_existing().one()


# ======================================================================================== RENDER_KEY

def test_render_key_is_sha256_of_canonical_json_and_is_stable():
    render_input = _input()
    key = render_key(render_input)
    assert key == hashlib.sha256(canonical_json(render_input).encode("utf-8")).hexdigest() and len(key) == 64
    assert key == render_key(catalog.build("price_cs", "BW"))                   # znovu sestavený vstup = stejný klíč
    payload = canonical_payload(render_input)
    assert payload["price"] == "29.90" and payload["currency"] == "CZK"          # cena jako normalizovaný decimal string
    assert payload["profile"] == {"width": 296, "height": 128, "palette": "BW", "rotation": 0, "render_format": "PNG"}
    assert payload["renderer_version"] == render_model.RENDERER_VERSION
    assert "unit_price" not in payload and "allergens" not in payload           # None se do kanonického JSON nedostane
    assert all(value is not None for element in payload["elements"] for value in element.values())


@pytest.mark.parametrize("change", [
    {"price": "30.90"}, {"currency": "EUR"}, {"template_version_id": str(uuid.uuid4())}, {"background": "RED"},
    {"renderer_version": "3"},
    {"profile": RenderProfile(width=250, height=122)}, {"profile": RenderProfile(width=296, height=128, palette="BWR")},
    {"profile": RenderProfile(width=296, height=128, rotation=90)},
    {"profile": RenderProfile(width=296, height=128, render_format="BMP1")},
    {"profile": RenderProfile(width=296, height=128, dpi=125)},
    {"unit_price": "59.80", "unit_price_unit": "kg"}, {"country_of_origin": "Itálie"}, {"allergens": ("lepek",)},
])
def test_render_key_changes_with_every_input_that_can_change_the_image(change):
    assert render_key(_input(**change)) != render_key(_input())


def test_render_key_follows_the_price_and_displayed_fields_only():
    case = catalog.CASES["price_cs"]
    profile = catalog.profile_for(case, "BW")

    def key(product=case["product"], base="29.90"):
        return render_key(build_render_input(case["template"], product, catalog._pricing(base), profile=profile)[0])

    assert key() != key(base="31.90")                                            # změna ceny
    renamed = SimpleNamespace(**{**vars(case["product"]), "name": "Mléko plnotučné 1 l"})
    assert key() != key(product=renamed)                                         # pole, které šablona zobrazuje
    other = SimpleNamespace(**{**vars(case["product"]), "id": uuid.uuid4(), "image_url": "x.png", "unit_price": Decimal("9")})
    assert key() == key(product=other)                                           # pole, která šablona NEzobrazuje
    assert key() == key()                                                        # čas ani pořadí volání do klíče nevstupuje


def test_adding_an_optional_field_does_not_change_any_existing_render_key():
    """Doplněk A2: nové volitelné pole (None) nevstupuje do kanonického JSON, klíče stávajících zařízení drží."""
    @dataclasses.dataclass(frozen=True, slots=True)
    class FutureRenderInput(RenderInput):
        deposit_amount: str | None = None                 # pole, které dnes neexistuje
        energy_class: str | None = None

    for name in catalog.CASES:
        current = catalog.build(name, "BW")
        future = FutureRenderInput(**{f.name: getattr(current, f.name) for f in dataclasses.fields(current)})
        assert canonical_json(future) == canonical_json(current), name
        assert render_key(future) == render_key(current), name
        assert render_key(dataclasses.replace(future, deposit_amount="3.00")) != render_key(current)
    # Totéž platí pro zákonná pole přidaná v 2B-10: nevyplněná nejsou v klíči vůbec.
    assert not set(canonical_payload(catalog.build("price_cs", "BW"))) & {
        "unit_price", "unit_price_unit", "reference_price_30d", "discount_pct", "country_of_origin", "quality_class",
        "variety", "allergens"}


def test_invalid_inputs_are_explicit_errors():
    for bad in ({"width": 0, "height": 128}, {"width": 296, "height": 128, "palette": "RGB"},
                {"width": 296, "height": 128, "rotation": 45}, {"width": 296, "height": 128, "render_format": ""}):
        with pytest.raises(RenderError) as error:
            RenderProfile(**bad)
        assert error.value.code == "RENDER_PROFILE_INVALID"
    with pytest.raises(RenderError) as error:
        _input(template_version_id="")
    assert error.value.code == "TEMPLATE_VERSION_MISSING"
    with pytest.raises(RenderError):
        _input(unit_price="1.00", unit_price_unit="tucet")
    assert (palette_code(["black", "white"]), palette_code(["white", "black", "red"])) == ("BW", "BWR")
    for colors in (["black", "white", "green"], ["black"], []):
        with pytest.raises(RenderError):
            palette_code(colors)


# ======================================================================================== ČISTÁ FUNKCE

def test_pipeline_is_a_pure_function_without_database_or_operations(db):
    """Doplněk B5: RenderInput -> artefakty bez DB, bez HardwareOperation a bez odeslání (shadow mód ji volá takto)."""
    operations_before = db.query(HardwareOperation).count()
    db.rollback()
    render_input = catalog.build("discount_with_30d_reference", "BWR")
    frozen = canonical_json(render_input)
    with SqlLog() as sql:
        first = render_artifacts(render_input, SimulatorEncoder(), with_panel=True)
        second = render_artifacts(render_input, SimulatorEncoder(), with_panel=True)
        without_encoder = render_artifacts(render_input)
        hot_path = render_artifacts(render_input, SimulatorEncoder())
    assert sql.statements == []                                                  # žádné SQL
    assert canonical_json(render_input) == frozen                                # vstup se nemění
    assert first == second                                                       # deterministické, bajt po bajtu
    assert (first.canonical.kind, first.panel.kind, first.wire.kind) == ("CANONICAL", "PANEL", "WIRE")
    assert without_encoder.wire is None and without_encoder.canonical == first.canonical and without_encoder.panel == first.panel
    # 8A-2B-9B: PANEL jen na vyžádání — simulátor ho nedeklaruje, takže v hot path nevzniká; obraz i otisk stejné.
    assert hot_path.panel is None and (hot_path.canonical, hot_path.wire, hot_path.content_fingerprint) == (
        first.canonical, first.wire, first.content_fingerprint)
    assert first.render_input == canonical_payload(render_input) and first.render_key == render_key(render_input)
    assert first.content_fingerprint == content_fingerprint(first.canonical.data)
    assert first.canonical.content_hash == hashlib.sha256(first.canonical.data).hexdigest()
    assert db.query(HardwareOperation).count() == operations_before


def test_render_package_does_not_import_persistence_or_pricing():
    """Jádro rendereru nezná DB modely, operace ani pricing; encodery neznají pricing/campaign/promotion."""
    forbidden_core = ("app.models", "app.services", "app.db", "sqlalchemy", "app.api", "app.worker")
    forbidden_encoder = ("pricing", "campaign", "promotion", "product", "app.services", "app.models", "app.render", "app.db")
    files = {path: forbidden_core for path in (_APP / "render").glob("*.py")}
    files[_APP / "hardware" / "encoding.py"] = forbidden_encoder
    files[_APP / "adapters" / "esl" / "encoders.py"] = forbidden_encoder
    assert len(files) >= 8
    for path, forbidden in files.items():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
        imported += [node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
        offenders = [name for name in imported if any(part in name for part in forbidden)]
        assert offenders == [], (path.name, offenders)
    # Za běhu: import encoderů do čistého interpretu nenatáhne žádný pricing / campaign / promotion modul.
    code = ("import sys, app.adapters.esl.encoders, app.hardware.encoding; "
            "print(sorted(m for m in sys.modules if any(p in m for p in ('pricing', 'campaign', 'promotion'))))")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=str(_APP.parent), timeout=120)
    assert result.returncode == 0 and result.stdout.strip() == "[]", (result.stdout, result.stderr[-500:])


# ======================================================================================== PANEL

def test_panel_transform_quantizes_without_dithering_and_rotates():
    image = Image.new("RGB", (4, 2), (255, 255, 255))
    for x, color in enumerate([(0, 0, 0), (120, 120, 120), (135, 135, 135), (250, 10, 10)]):
        image.putpixel((x, 0), color)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")

    def pixels(profile):
        panel = to_panel(buffer.getvalue(), profile)
        decoded = Image.open(io.BytesIO(panel.data))
        return panel, [decoded.convert("RGB").getpixel((x, y)) for y in range(decoded.height) for x in range(decoded.width)]

    black, white, red = (0, 0, 0), (255, 255, 255), (255, 0, 0)
    bw, bw_pixels = pixels(RenderProfile(width=4, height=2, palette="BW"))
    assert bw_pixels == [black, black, white, black, white, white, white, white]   # práh 127/128; červená na BW -> černá
    assert (bw.width, bw.height, bw.palette, bw.format) == (4, 2, "BW", "PNG")
    _, bwr_pixels = pixels(RenderProfile(width=4, height=2, palette="BWR"))
    assert bwr_pixels[:4] == [black, black, white, red]
    rotated, rotated_pixels = pixels(RenderProfile(width=4, height=2, palette="BWR", rotation=90))
    assert (rotated.width, rotated.height) == (2, 4)                             # 90° po směru hodin
    assert rotated_pixels == [white, black, white, black, white, white, white, red]
    upside, upside_pixels = pixels(RenderProfile(width=4, height=2, palette="BWR", rotation=180))
    assert (upside.width, upside.height) == (4, 2) and upside_pixels == list(reversed(bwr_pixels))
    assert to_panel(buffer.getvalue(), RenderProfile(width=4, height=2)).data == bw.data   # deterministické
    with pytest.raises(RenderError) as error:
        to_panel(buffer.getvalue(), RenderProfile(width=8, height=2))
    assert error.value.code == "CANONICAL_INVALID"
    with pytest.raises(RenderError):
        to_panel(b"not an image", RenderProfile(width=4, height=2))


# ======================================================================================== ENCODERY

def _encoder_input() -> EncoderInput:
    rendered = render_artifacts(catalog.build("price_cs", "BWR"))
    return EncoderInput(canonical=rendered.canonical.data, canonical_format="PNG", panel=rendered.panel.data,
                        panel_format="PNG", width=296, height=128, palette="BWR", rotation=0, render_format="PNG")


def test_simulator_encoder_conformance():
    encoder, source = SimulatorEncoder(), _encoder_input()
    before = dataclasses.asdict(source)
    first, second = encoder.encode(source), encoder.encode(source)
    assert isinstance(encoder, WireEncoder) and (encoder.encoder_key, encoder.encoder_version) == ("simulator.png", "1")
    assert first == second and isinstance(first, EncodedPayload)                 # čistá funkce
    assert dataclasses.asdict(source) == before                                  # vstup se nemění
    assert first.format == "PNG" and first.checksum == hashlib.sha256(first.data).hexdigest()
    assert first.data == source.canonical                                        # virtuální displej = kanonický PNG
    assert "canonical" not in repr(source).split("canonical_format")[0]          # bajty se nevypisují
    with pytest.raises(ValueError):
        encoder.encode(dataclasses.replace(source, canonical_format="BMP"))
    # Adaptér encoder deklaruje v capabilities a vydává ho; jádro ho získá přes registry, ne importem.
    adapter = get_adapter_v2("simulator")
    capabilities = adapter.describe().capabilities
    assert (capabilities.encoder_key, capabilities.encoder_version) == (encoder.encoder_key, encoder.encoder_version)
    assert isinstance(adapter.wire_encoder(), SimulatorEncoder) and isinstance(encoder_for("simulator"), SimulatorEncoder)
    assert encoder_for(None) is None and encoder_for("no-such-adapter") is None
    # Wire artefakt z pipeline = přesně to, co vrací encode() kontraktu v2 (žádné dvě cesty kódování).
    rendered = render_artifacts(catalog.build("price_cs", "BW"), encoder)
    assert rendered.wire.data == rendered.canonical.data and rendered.wire.content_hash == rendered.canonical.content_hash
    assert (rendered.wire.encoder_key, rendered.wire.encoder_version) == ("simulator.png", "1")


def test_minew_encoder_is_a_stub_returning_not_supported():
    encoder = MinewAdapter().wire_encoder()
    assert isinstance(encoder, MinewEncoder) and isinstance(encoder, WireEncoder)
    with pytest.raises(EncoderNotSupported) as error:
        encoder.encode(_encoder_input())
    assert error.value.code == "NOT_SUPPORTED"
    with pytest.raises(EncoderNotSupported):
        render_artifacts(catalog.build("price_cs", "BW"), encoder)               # pipeline nic nevymýšlí
    assert "minew" not in _ADAPTERS                                              # stub se neregistruje jako funkční adaptér


# ======================================================================================== ARTIFACT STORE

def test_store_dedupes_inside_a_tenant_and_keeps_the_render_input(db, tenant):
    render_input = catalog.build("price_cs", "BW")
    key = render_key(render_input)
    first = artifact_service.ensure_rendered(db, tenant.id, render_input, SimulatorEncoder())
    assert first.rendered and artifact_service.STATS.renders == 1
    rows = {row.kind: row for row in _artifacts(db, tenant.id, key)}
    assert set(rows) == {"CANONICAL", "WIRE"}              # 8A-2B-9B: PANEL jen pro encodery, které ho deklarují
    canonical, wire = rows["CANONICAL"], rows["WIRE"]
    assert (first.canonical.id, first.wire.id) == (canonical.id, wire.id)
    assert canonical.content_fingerprint == first.content_fingerprint == content_fingerprint(first.canonical_data)
    assert canonical.render_input == canonical_payload(render_input)             # doplněk B4: vstup u CANONICAL artefaktu
    assert canonical.render_input["price"] == "29.90" and canonical.render_ms is not None
    assert (wire.render_input, wire.content_fingerprint) == (None, None)
    assert (wire.encoder_key, wire.encoder_version, canonical.encoder_key) == ("simulator.png", "1", None)
    for row in rows.values():
        data = artifact_service.artifact_bytes(db, tenant.id, row.id)
        assert row.storage_uri == f"db:{row.id}" and row.size_bytes == len(data)
        assert row.content_hash == hashlib.sha256(data).hexdigest() and (row.width, row.height) == (296, 128)
    assert (canonical.palette, wire.palette, canonical.format) == ("RGB", "BW", "PNG")

    # Zásah v paměti procesu: žádné SQL, žádný render.
    with SqlLog() as sql:
        again = artifact_service.ensure_rendered(db, tenant.id, render_input, SimulatorEncoder())
    assert sql.statements == [] and again is first and artifact_service.STATS.renders == 1
    # Nový proces (prázdná paměť): JEDEN lookup podle render_key, žádný render, stejné řádky.
    artifact_service.forget()
    with SqlLog() as sql:
        from_db = artifact_service.ensure_rendered(db, tenant.id, render_input, SimulatorEncoder())
    assert len(sql.touching("rendered_artifacts")) == 1 and not from_db.rendered and artifact_service.STATS.renders == 1
    assert (from_db.canonical.id, from_db.wire.id, from_db.content_fingerprint) == (canonical.id, wire.id, first.content_fingerprint)
    assert from_db.payload.data == first.payload.data and from_db.payload.checksum == wire.content_hash
    assert len(_artifacts(db, tenant.id, key)) == 2

    # Jiný render_key se STEJNÝM obrazem (jiná verze šablony, stejné prvky): obsah se neduplikuje.
    alias = dataclasses.replace(render_input, template_version_id=str(uuid.uuid4()))
    aliased = artifact_service.ensure_rendered(db, tenant.id, alias, SimulatorEncoder())
    assert aliased.rendered and (aliased.canonical.id, aliased.wire.id) == (canonical.id, wire.id)
    assert db.query(RenderedArtifact).filter(RenderedArtifact.tenant_id == tenant.id).count() == 2


def test_no_dedupe_or_lookup_across_tenants(db, tenant):
    other = Tenant(name="Other", slug=f"other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    render_input = catalog.build("price_cs", "BW")
    key = render_key(render_input)
    mine = artifact_service.ensure_rendered(db, tenant.id, render_input, SimulatorEncoder())
    artifact_service.forget()
    assert artifact_service.lookup(db, other.id, key, SimulatorEncoder()) is None  # cizí tenant: miss, i když obsah existuje
    db.rollback()
    theirs = artifact_service.ensure_rendered(db, other.id, render_input, SimulatorEncoder())
    assert theirs.rendered and artifact_service.STATS.renders == 2               # druhý tenant renderuje sám
    assert theirs.canonical.content_hash == mine.canonical.content_hash and theirs.canonical.id != mine.canonical.id
    assert len(_artifacts(db, tenant.id, key)) == len(_artifacts(db, other.id, key)) == 2
    assert artifact_service.artifact_bytes(db, other.id, mine.canonical.id) is None   # bajty cizího artefaktu nejdou přečíst
    assert artifact_service.describe(db, other.id, [mine.canonical.id, mine.wire.id]) == {}
    assert artifact_service.load_sibling(db, other.id, mine.canonical.id, "CANONICAL") is None
    assert artifact_service.panel_preview(db, other.id, mine.canonical.id) is None
    assert artifact_service.panel_preview(db, tenant.id, mine.canonical.id) is not None


def test_two_workers_with_the_same_render_key_produce_one_artifact(db, tenant, monkeypatch):
    """Oba workery minou cache i lookup a oba renderují; unikátní index + ON CONFLICT z toho udělá jeden řádek."""
    render_input = catalog.build("price_four_digits", "BWR")
    key = render_key(render_input)
    barrier, results, errors = threading.Barrier(2, timeout=30), [], []
    real_render = artifact_service.render_artifacts

    def render_together(*args, **kwargs):
        barrier.wait()                                    # oba jsou za lookupem (miss) a před zápisem
        return real_render(*args, **kwargs)

    monkeypatch.setattr(artifact_service, "render_artifacts", render_together)

    def worker():
        try:
            with SessionLocal() as session:
                artifact_service.forget()
                results.append(artifact_service.ensure_rendered(session, tenant.id, render_input, SimulatorEncoder()))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert errors == [] and len(results) == 2 and artifact_service.STATS.renders == 2
    assert results[0].canonical.id == results[1].canonical.id and results[0].wire.id == results[1].wire.id
    rows = _artifacts(db, tenant.id, key)
    assert sorted(row.kind for row in rows) == ["CANONICAL", "WIRE"]              # jeden artefakt každého druhu


def test_render_never_runs_inside_a_transaction(db, tenant, monkeypatch):
    seen = []
    real_render = artifact_service.render_artifacts

    def checked(*args, **kwargs):
        seen.append(db.in_transaction())
        return real_render(*args, **kwargs)

    monkeypatch.setattr(artifact_service, "render_artifacts", checked)
    artifact_service.ensure_rendered(db, tenant.id, catalog.build("unit_price", "BW"), SimulatorEncoder())
    assert seen == [False]                                                       # čtecí transakce lookupu je ukončená
    # Session s rozdělanými změnami render odmítne (držela by zámky po dobu CPU práce).
    tenant.name = "rozdělaná změna"
    with pytest.raises(artifact_service.RenderInTransactionError):
        artifact_service.ensure_rendered(db, tenant.id, catalog.build("allergens", "BW"), SimulatorEncoder())
    db.rollback()
    assert seen == [False]


def test_failed_render_stores_nothing(db, tenant):
    broken = dataclasses.replace(catalog.build("price_cs", "BW"),
                                 elements=(RenderElement(kind="BOX", x=1, y=1),))   # grafický prvek bez rozměrů
    with pytest.raises(RenderError) as error:
        artifact_service.ensure_rendered(db, tenant.id, broken, SimulatorEncoder())
    assert error.value.code == "TEMPLATE_INVALID"
    assert _artifacts(db, tenant.id) == [] and artifact_service.cached(tenant.id, render_key(broken), SimulatorEncoder()) is None


# ======================================================================================== HOT PATH

def test_update_references_artifacts_instead_of_base64(db, world):
    item = _update(db, world)
    device, operation = world.device, _op(db, item.hardware_operation_id)
    render = db.get(ESLRender, item.render_id)
    assert (item.status, operation.status, device.display_sync_state) == (JobStatus.SUCCESS, "CONFIRMED", "IN_SYNC")
    # Do starého sloupce se nezapisuje; render i operace odkazují na artefakty.
    assert render.image_base64 is None and render.canonical_artifact_id == operation.canonical_artifact_id is not None
    assert operation.wire_artifact_id is not None and operation.render_id == render.id
    rows = {row.id: row for row in _artifacts(db, world.tenant.id)}
    canonical, wire = rows[operation.canonical_artifact_id], rows[operation.wire_artifact_id]
    assert (canonical.kind, wire.kind, wire.encoder_key) == ("CANONICAL", "WIRE", "simulator.png")
    assert render.rendered_data["render_key"] == canonical.render_key == wire.render_key
    # desired otisk = otisk kanonických pixelů artefaktu = totéž, co vracel renderer před 2B-10.
    assert device.desired_fingerprint == device.confirmed_fingerprint == canonical.content_fingerprint
    data = artifact_service.artifact_bytes(db, world.tenant.id, canonical.id)
    assert content_fingerprint(data) == device.desired_fingerprint
    assert canonical.render_input["price"] == "20.00" and canonical.render_input["currency"] == "CZK"
    assert "20.00 CZK" in [element["text"] for element in canonical.render_input["elements"]]
    assert artifact_service.STATS.renders == 1
    # Stejný obsah znovu: žádný nový render, žádný nový artefakt, žádná nová verze.
    version = device.desired_version
    again = _update(db, world)
    assert again.status == JobStatus.SUCCESS and world.device.desired_version == version
    assert artifact_service.STATS.renders == 1 and len(_artifacts(db, world.tenant.id)) == 2


def test_render_runs_outside_the_device_lock_and_outside_any_transaction(db, world, monkeypatch):
    seen = {}
    real_render = artifact_service.render_artifacts

    def checked(*args, **kwargs):
        seen["in_transaction"] = db.in_transaction()
        with SessionLocal() as other:                     # zámek zařízení musí být volný: NOWAIT jinak selže
            other.execute(text("SELECT id FROM esl_devices WHERE id = :id FOR UPDATE NOWAIT"), {"id": world.device.id})
            other.rollback()
        seen["lock_free"] = True
        return real_render(*args, **kwargs)

    monkeypatch.setattr(artifact_service, "render_artifacts", checked)
    item = _update(db, world)
    assert seen == {"in_transaction": False, "lock_free": True}
    assert item.status == JobStatus.SUCCESS and world.device.display_sync_state == "IN_SYNC"


_FLEET_TABLES = ("esl_update_job_items", "esl_update_jobs", "hardware_operation_attempts", "hardware_operations",
                 "esl_renders", "esl_assignments", "esl_devices")


@pytest.fixture()
def fleet(db, tenant):
    """150 prodejen, v každé jedno zařízení se STEJNÝM produktem; dva render profily (2x 75). Po testu smazáno."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("20.00"), name="Mléko")
    devices = []
    for number in range(150):
        store = Store(tenant_id=tenant.id, name=f"Prodejna {number:03d}", address="", city="", postal_code="")
        db.add(store)
        db.flush()
        device = ESLDevice(
            tenant_id=tenant.id, hardware_id=f"FL-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
            display_width=296 if number % 2 == 0 else 250, display_height=128 if number % 2 == 0 else 122,
            display_colors=["black", "white"], store_id=store.id, assigned_product_id=product.id,
        )
        db.add(device)
        devices.append(device)
    db.commit()
    yield SimpleNamespace(tenant=tenant, product=product, device_ids=[device.id for device in devices])
    with SessionLocal() as session:
        for table in _FLEET_TABLES:
            session.execute(text(f"DELETE FROM {table} WHERE tenant_id = :t"), {"t": tenant.id})
        session.commit()


def _update_fleet(db, fleet) -> list[ESLUpdateJobItem]:
    job = create_update_job(db, tenant_id=fleet.tenant.id, device_ids=fleet.device_ids, requested_by=None, reason="TEST")
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    for item in items:
        process_job_item(db, job, item)
    db.rollback()
    return items


def test_price_change_on_150_stores_renders_once_per_profile_not_per_device(db, fleet):
    _update_fleet(db, fleet)
    assert artifact_service.STATS.renders == 2                                   # 2 profily, 150 zařízení
    assert db.query(RenderedArtifact).filter(RenderedArtifact.tenant_id == fleet.tenant.id).count() == 4

    fleet.product.base_price = Decimal("24.90")                                  # změna ceny jednoho produktu
    db.commit()
    artifact_service.STATS.reset()
    with SqlLog() as sql:
        items = _update_fleet(db, fleet)
    assert artifact_service.STATS.renders == 2                                   # = počet různých (template_version, profil)
    assert artifact_service.STATS.memory_hits == 148                             # ostatní zařízení obsloužila paměť procesu
    # Dotaz na artefakt není per zařízení: 2x lookup (miss) + 2x zápis nových artefaktů (týmž příkazem, který
    # znovu zamyká zařízení a položku), nic dalšího.
    assert len(sql.touching("rendered_artifacts")) == 4, sql.touching("rendered_artifacts")
    assert len([s for s in sql.touching("rendered_artifacts") if "INSERT INTO rendered_artifacts" in s and "FOR UPDATE" in s]) == 2
    operations = db.query(HardwareOperation).filter(HardwareOperation.id.in_([item.hardware_operation_id for item in items])).all()
    assert len(operations) == 150 and {operation.status for operation in operations} == {"CONFIRMED"}
    assert len({operation.wire_artifact_id for operation in operations}) == 2
    assert len({operation.canonical_artifact_id for operation in operations}) == 2
    states = db.execute(text("SELECT display_sync_state, count(*) FROM esl_devices WHERE tenant_id = :t GROUP BY 1"),
                        {"t": fleet.tenant.id}).all()
    assert [tuple(row) for row in states] == [("IN_SYNC", 150)]
    renders = db.query(ESLRender).filter(ESLRender.tenant_id == fleet.tenant.id).all()
    assert len(renders) == 300 and all(render.image_base64 is None for render in renders)
    stored = db.execute(text("SELECT count(*), sum(size_bytes) FROM rendered_artifacts WHERE tenant_id = :t"),
                        {"t": fleet.tenant.id}).one()
    assert stored[0] == 8 and stored[1] < 150 * 2000                             # 8 artefaktů místo 300 base64 obrazů


def test_cache_hit_adds_no_sql_per_device(db, fleet):
    """Zásah cache v dávce: příprava + odeslání zařízení nesáhne na rendered_artifacts ani na esl_device_models."""
    _update_fleet(db, fleet)
    fleet.product.base_price = Decimal("21.90")
    db.commit()
    _update_fleet(db, fleet)                              # naplní paměť procesu pro novou cenu
    fleet.product.base_price = Decimal("20.00")           # zpět na obsah, který už artefakty má
    db.commit()
    artifact_service.forget()
    job = create_update_job(db, tenant_id=fleet.tenant.id, device_ids=fleet.device_ids, requested_by=None, reason="TEST")
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    for item in items[:2]:                                # první zařízení každého profilu načte artefakty z DB (bez renderu)
        process_job_item(db, job, item)
    artifact_service.STATS.reset()
    # Nápověda režimu prodejen má TTL 5 s; obnovit ji předem, ať jedno zařízení z měřených nedostane dotaz navíc (8A-SCALE-1G).
    store_mode_lookup.load_non_live(db)
    db.rollback()
    counts = []
    for item in items[2:12]:
        with SqlLog() as sql:
            process_job_item(db, job, item)
        counts.append(len(sql.statements))
        assert sql.touching("rendered_artifacts") == [] and sql.touching("esl_device_models") == []
    db.rollback()
    assert artifact_service.STATS.renders == 0 and artifact_service.STATS.db_hits == 0
    assert len(set(counts)) == 1, counts                  # stejný počet SQL na zařízení, bez N+1


# ======================================================================================== CHYBOVÉ CESTY

class _NoHardware:
    """Stráž: během bloku nesmí být adaptér vůbec zavolán."""

    def __init__(self, monkeypatch):
        self.calls = []
        monkeypatch.setattr(SimulatorAdapter, "submit", lambda _self, _context, requests: self.calls.append("submit") or [])
        monkeypatch.setattr(SimulatorAdapter, "query", lambda _self, _context, targets, **_kw: self.calls.append("query") or [])


def _failed_audit(db, device) -> dict:
    row = (db.query(AuditLog).filter(AuditLog.entity_id == str(device.id), AuditLog.success.is_(False))
           .order_by(AuditLog.timestamp.desc()).first())
    return row.details if row is not None else {}


def _assert_explicit_render_failure(db, world, item, code: str, guard) -> None:
    db.refresh(world.device)
    assert guard.calls == []                                                     # žádný kontakt hardware
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED) and item.hardware_operation_id is None
    assert f"[{code}]" in item.last_error and "Cenovku nelze vykreslit" in item.last_error
    assert world.device.display_sync_state == "FAILED" and world.device.desired_fingerprint is None
    details = _failed_audit(db, world.device)
    assert (details["stage"], details["error_code"], details["failure_class"], details["normalized_failure"]) == (
        "render_failed", code, "PAYLOAD_UNAVAILABLE", "CONFIG_ERROR")
    assert db.query(HardwareOperation).filter(
        HardwareOperation.device_id == world.device.id, HardwareOperation.status.notin_(("CANCELLED",))).count() == 0
    assert db.query(RenderedArtifact).filter(RenderedArtifact.tenant_id == world.tenant.id).count() == 0


def test_missing_device_model_profile_fails_explicitly_without_hardware(db, world, monkeypatch):
    model = ESLDeviceModel(adapter_key="simulator", external_model_code=f"M-{uuid.uuid4().hex[:8]}", name="Bez palety",
                           display_width=296, display_height=128, color_palette=["black", "white", "purple"], render_format="PNG")
    db.add(model)
    db.commit()
    world.device.device_model_id = model.id
    db.commit()
    guard = _NoHardware(monkeypatch)
    _assert_explicit_render_failure(db, world, _update(db, world), "RENDER_PROFILE_INVALID", guard)


def test_missing_font_fails_explicitly_without_hardware(db, world, monkeypatch):
    from app.render import fonts
    monkeypatch.setattr(fonts, "ASSETS_DIR", "/nonexistent")
    fonts.load_font.cache_clear()
    guard = _NoHardware(monkeypatch)
    try:
        _assert_explicit_render_failure(db, world, _update(db, world), "FONT_MISSING", guard)
    finally:
        monkeypatch.undo()
        fonts.load_font.cache_clear()


def test_zero_price_fails_explicitly_and_never_renders(db, world, monkeypatch):
    """Efektivní cena 0 (např. chybně zadaná akce): žádný obraz s nulovou cenou, žádné odeslání."""
    from app.services import esl_update_service as service
    real = service.resolve_render_decision

    def zero_price(*args, **kwargs):
        pricing, template_version, background, fingerprint = real(*args, **kwargs)
        return dataclasses.replace(pricing, effective_price=Decimal("0.00")), template_version, background, fingerprint

    monkeypatch.setattr(service, "resolve_render_decision", zero_price)
    guard = _NoHardware(monkeypatch)
    _assert_explicit_render_failure(db, world, _update(db, world), "PRICE_MISSING", guard)


def test_missing_template_version_fails_without_hardware_as_before(db, tenant, store, monkeypatch):
    product = _product(db, tenant, base_price=Decimal("20.00"))
    device = _business_device(db, tenant, product=product, store=store)          # tenant nemá žádnou šablonu
    site = SimpleNamespace(tenant=tenant, device=device)
    guard = _NoHardware(monkeypatch)
    item = _update(db, site)
    assert guard.calls == [] and item.hardware_operation_id is None and "šablonu" in item.last_error
    assert device.display_sync_state == "FAILED" and _failed_audit(db, device)["stage"] == "no_template_available"


def test_device_with_model_renders_at_model_resolution_and_palette(db, world):
    model = ESLDeviceModel(adapter_key="simulator", external_model_code=f"M-{uuid.uuid4().hex[:8]}", name="2.13 BWR",
                           display_width=250, display_height=122, dpi=130, color_palette=["black", "white", "red"],
                           render_format="PNG", capabilities={"rotation": 90})
    db.add(model)
    db.commit()
    world.device.device_model_id = model.id               # zařízení samo hlásí 296x128: rozhoduje model
    db.commit()
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    rows = {row.kind: row for row in _artifacts(db, world.tenant.id)}
    assert item.status == JobStatus.SUCCESS and operation.canonical_artifact_id == rows["CANONICAL"].id
    assert (rows["CANONICAL"].width, rows["CANONICAL"].height) == (250, 122)
    assert "PANEL" not in rows                             # simulátor panel nedeklaruje; náhled ho spočítá na vyžádání
    _hash, panel_bytes = artifact_service.panel_preview(db, world.tenant.id, rows["CANONICAL"].id)
    panel_image = Image.open(io.BytesIO(panel_bytes))
    assert (panel_image.size, panel_image.mode) == ((122, 250), "P")                 # rotace 90°, paleta BWR
    assert len(panel_image.getpalette()) == 9
    assert rows["CANONICAL"].render_input["profile"] == {
        "width": 250, "height": 122, "palette": "BWR", "rotation": 90, "render_format": "PNG", "dpi": 130}
    assert render_profile.is_legacy(world.device) is False


def test_legacy_device_without_model_uses_its_own_dimensions(db, world):
    assert world.device.device_model_id is None and render_profile.is_legacy(world.device)
    profile = render_profile.render_profile_of(db, world.device)
    assert (profile.width, profile.height, profile.palette, profile.rotation) == (296, 128, "BW", 0)
    _update(db, world)
    assert world.device.device_model_id is None           # nic se automaticky nedoplňuje
    assert render_profile.legacy_palette(["black", "white", "red"]) == "BWR"
    assert render_profile.legacy_palette(None) == render_profile.legacy_palette(["weird"]) == "BW"


def _prepare(db, world):
    """Jen příprava (desired + operace QUEUED s artefakty), bez fyzického provedení."""
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = prepare_display_update(db, job, item)
    db.execute(text("UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id"),
               {"id": operation_id})
    db.commit()
    return item, operation_id


def test_prepared_operation_is_sent_from_its_stored_wire_artifact(db, world):
    item, operation_id = _prepare(db, world)
    artifact_service.forget()                              # jiný proces: payload se čte z DB
    with SqlLog() as sql:
        run = hw_ops.run_operation(db, operation_id)
    assert run.status == "CONFIRMED" and len(sql.touching("FROM rendered_artifacts")) == 1   # jeden dotaz na oba artefakty
    assert sql.touching("FROM esl_renders") == []          # legacy render se nečte
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC" and artifact_service.STATS.renders == 1


def test_missing_or_mismatching_artifact_fails_the_operation_without_hardware(db, world, monkeypatch):
    item, operation_id = _prepare(db, world)
    operation = _op(db, operation_id)
    guard = _NoHardware(monkeypatch)
    # Kanonický artefakt nese jiný obsah, než jaký má operace doručit: nic se neodešle.
    db.execute(text("UPDATE rendered_artifacts SET content_fingerprint = :fp WHERE id = :id"),
               {"fp": "f" * 64, "id": operation.canonical_artifact_id})
    db.commit()
    run = hw_ops.run_operation(db, operation_id)
    operation = _op(db, operation_id)
    assert (run.status, operation.failure_class, operation.failure_code) == ("FAILED", "PAYLOAD_UNAVAILABLE", "ARTIFACT_FINGERPRINT_MISMATCH")
    assert guard.calls == []

    # Artefakt zmizel (smazaný řádek -> ON DELETE SET NULL): operace nemá payload, legacy render je bez obrazu.
    item, operation_id = _prepare(db, SimpleNamespace(**{**vars(world)}))
    db.execute(text("DELETE FROM rendered_artifacts WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.commit()
    artifact_service.forget()
    operation = _op(db, operation_id)
    assert operation.canonical_artifact_id is None and operation.wire_artifact_id is None
    run = hw_ops.run_operation(db, operation_id)
    operation = _op(db, operation_id)
    assert (run.status, operation.failure_class, operation.failure_code) == ("FAILED", "PAYLOAD_UNAVAILABLE", "RENDER_IMAGE_MISSING")
    assert guard.calls == []


class _UnsupportedEncoderAdapter(SimulatorAdapter):
    """Adaptér, jehož encoder wire formát neumí (jako Minew stub)."""

    def wire_encoder(self):
        return MinewEncoder()

    def encode(self, image, model=None):
        return self.wire_encoder().encode(None)


def test_encoder_not_supported_fails_the_operation_without_hardware(db, world, monkeypatch):
    original = _ADAPTERS["simulator"]
    register_adapter("simulator", _UnsupportedEncoderAdapter())
    guard = _NoHardware(monkeypatch)
    try:
        item = _update(db, world)
    finally:
        register_adapter("simulator", original)
    operation = _op(db, item.hardware_operation_id)
    assert guard.calls == []                                                     # hardware nebyl osloven
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "NOT_SUPPORTED", "ENCODER_NOT_SUPPORTED")
    assert item.status == JobStatus.FAILED and "Minew encoder" in (operation.failure_message or "")
    kinds = sorted(row.kind for row in _artifacts(db, world.tenant.id))
    assert kinds == ["CANONICAL", "PANEL"] and operation.wire_artifact_id is None   # obsah existuje, wire nevznikl
    assert operation.canonical_artifact_id is not None


def test_operation_created_before_2b10_is_still_sent_from_its_legacy_render(db, world):
    """Historická operace: jen render_id + image_base64, žádné artefakty. Odešle se beze změny chování."""
    import base64
    item, operation_id = _prepare(db, world)
    operation = _op(db, operation_id)
    data = artifact_service.artifact_bytes(db, world.tenant.id, operation.canonical_artifact_id)
    db.execute(text("UPDATE esl_renders SET image_base64 = :b64, canonical_artifact_id = NULL WHERE id = :id"),
               {"b64": base64.b64encode(data).decode("ascii"), "id": operation.render_id})
    db.execute(text("UPDATE hardware_operations SET wire_artifact_id = NULL, canonical_artifact_id = NULL WHERE id = :id"),
               {"id": operation_id})
    db.execute(text("DELETE FROM rendered_artifacts WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.commit()
    artifact_service.forget()
    with SqlLog() as sql:
        run = hw_ops.run_operation(db, operation_id)
    db.refresh(world.device)
    assert run.status == "CONFIRMED" and world.device.display_sync_state == "IN_SYNC"
    assert sql.touching("FROM rendered_artifacts") == [] and len(sql.touching("FROM esl_renders")) == 1
    assert world.device.confirmed_fingerprint == content_fingerprint(data)


# ======================================================================================== KOMPATIBILITA OTISKU

def _legacy_state(db, world):
    """Zařízení přesně ve stavu před 2B-10: IN_SYNC, render s base64, operace bez artefaktů, žádné artefakty."""
    import base64
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    data = artifact_service.artifact_bytes(db, world.tenant.id, operation.canonical_artifact_id)
    # Obraz, který by uložil renderer před 2B-10 (render_template), má stejné pixely a tedy stejný otisk.
    db.execute(text("UPDATE esl_renders SET image_base64 = :b64, canonical_artifact_id = NULL WHERE esl_device_id = :d"),
               {"b64": base64.b64encode(data).decode("ascii"), "d": world.device.id})
    db.execute(text("UPDATE hardware_operations SET wire_artifact_id = NULL, canonical_artifact_id = NULL WHERE device_id = :d"),
               {"d": world.device.id})
    db.execute(text("DELETE FROM rendered_artifacts WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.commit()
    artifact_service.forget()
    artifact_service.STATS.reset()
    db.refresh(world.device)
    return data


def _device_state(db, device) -> tuple:
    row = db.execute(text(
        "SELECT display_sync_state, desired_fingerprint, confirmed_fingerprint, desired_version, applied_fingerprint, "
        "(SELECT count(*) FROM hardware_operations o WHERE o.device_id = d.id), "
        "(SELECT count(*) FROM esl_update_job_items i WHERE i.esl_device_id = d.id) FROM esl_devices d WHERE d.id = :id"),
        {"id": device.id}).one()
    return tuple(row)


def test_deployment_creates_no_operation_and_keeps_sync_state(db, world):
    """Sekce 5: po nasazení (staré řádky, nový kód) žádný periodický průchod nic neodešle ani nezmění sync stav."""
    from app import worker
    from app.services.esl_update_service import reconcile_campaign_render_state
    _legacy_state(db, world)
    before = _device_state(db, world.device)
    assert before[0] == "IN_SYNC" and before[1] == before[2]
    reconcile_campaign_render_state(db, tenant_id=world.tenant.id)               # reconciliace obchodního rozhodnutí
    db.rollback()
    worker.poll_one_device(db, world.tenant.id, world.device.id, {})             # poll cyklus (readback)
    db.rollback()
    store_summary_service.recompute(db)                                          # přepočet souhrnů
    artifact_service.collect_garbage(db)                                         # GC artefaktů
    worker.dispatch_hardware_operations_task()                                   # tick dispatcheru
    db.rollback()
    assert _device_state(db, world.device) == before                             # 0 nových operací, 0 jobů, stejný stav
    assert db.query(RenderedArtifact).filter(RenderedArtifact.tenant_id == world.tenant.id).count() == 0
    assert artifact_service.STATS.renders == 0                                   # nic se samo nepřerenderovalo


def test_pipeline_fingerprint_equals_the_pre_2b10_fingerprint(db, world):
    """Vzorec desired_fingerprint se nemění: nová příprava téhož obsahu nezvedne verzi a nic znovu neodešle."""
    old_image = _legacy_state(db, world)
    before = _device_state(db, world.device)
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(world.device)
    after = _device_state(db, world.device)
    assert world.device.desired_fingerprint == before[1] == content_fingerprint(old_image)
    assert (after[0], after[3]) == ("IN_SYNC", before[3])                        # stejná verze desired obsahu
    canonical = next(row for row in _artifacts(db, world.tenant.id) if row.kind == "CANONICAL")
    assert artifact_service.artifact_bytes(db, world.tenant.id, canonical.id) == old_image   # bajtově stejný PNG
    assert canonical.content_fingerprint == before[1]


def test_simulator_view_finds_the_price_of_the_displayed_artifact(db, world):
    _update(db, world)
    admin = _user(db, world.tenant, RoleName.TENANT_ADMIN)
    body = client.get(f"/api/esl/{world.device.id}/simulator", headers=_auth(admin)).json()
    assert (body["display"]["confirmed_price"], body["display"]["in_sync"]) == (20.0, True)


# ======================================================================================== GC

def _age(db, tenant_id, days: float, key: str | None = None) -> None:
    sql = "UPDATE rendered_artifacts SET last_referenced_at = now() - make_interval(secs => :s) WHERE tenant_id = :t"
    params = {"s": days * 86400, "t": tenant_id}
    if key is not None:
        sql, params = sql + " AND render_key = :k", {**params, "k": key}
    db.execute(text(sql), params)
    db.commit()


def _gc(db, tenant, **kwargs) -> dict:
    return artifact_service.collect_garbage(db, tenant_id=tenant.id, **kwargs)


def _kinds(db, tenant) -> list[str]:
    return sorted(row.kind for row in _artifacts(db, tenant.id))


def test_gc_deletes_only_unreferenced_artifacts_older_than_grace(db, tenant):
    old = artifact_service.ensure_rendered(db, tenant.id, catalog.build("price_cs", "BW"), SimulatorEncoder())
    artifact_service.ensure_rendered(db, tenant.id, catalog.build("unit_price", "BW"), SimulatorEncoder())
    _age(db, tenant.id, 8, old.render_key)                 # jen první sada je starší než grace 7 dní
    preview = _gc(db, tenant, dry_run=True)
    assert (preview["mode"], preview["eligible_in_first_batch"], preview["deleted"]) == ("dry-run", 2, 0)
    assert len(_artifacts(db, tenant.id)) == 4             # dry-run nic nemaže
    report = _gc(db, tenant)
    assert (report["deleted"], report["batches"], report["grace_days"]) == (2, 1, 7.0) and report["freed_bytes"] > 0
    assert {row.render_key for row in _artifacts(db, tenant.id)} != {old.render_key} and len(_artifacts(db, tenant.id)) == 2
    assert _gc(db, tenant)["deleted"] == 0                 # idempotentní
    assert artifact_service.cached(tenant.id, old.render_key, SimulatorEncoder()) is None   # paměť procesu zahozena
    # Grace nejde stáhnout pod 1 den ani parametrem.
    assert _gc(db, tenant, grace_days=0.0)["grace_days"] == 1.0 and len(_artifacts(db, tenant.id)) == 2


def test_gc_runs_in_bounded_batches(db, tenant):
    for name in ("price_cs", "unit_price", "allergens"):
        artifact_service.ensure_rendered(db, tenant.id, catalog.build(name, "BW"), SimulatorEncoder())
    _age(db, tenant.id, 30)
    report = _gc(db, tenant, batch_size=2, max_batches=2)
    assert (report["deleted"], report["batches"]) == (4, 2) and len(_artifacts(db, tenant.id)) == 2   # zbytek příště
    assert _gc(db, tenant, batch_size=2, max_batches=10)["deleted"] == 2


def test_gc_never_deletes_artifacts_of_an_open_operation(db, world):
    item, operation_id = _prepare(db, world)               # operace QUEUED (ne-terminální)
    _age(db, world.tenant.id, 365)
    assert _gc(db, world.tenant)["deleted"] == 0 and _kinds(db, world.tenant) == ["CANONICAL", "WIRE"]
    assert hw_ops.run_operation(db, operation_id).status == "CONFIRMED"          # payload je stále k dispozici


def test_gc_keeps_last_attempt_and_confirmed_content_and_frees_superseded(db, world):
    first = _update(db, world)                             # obsah A potvrzen
    key_a = db.get(ESLRender, first.render_id).rendered_data["render_key"]
    _age(db, world.tenant.id, 365)
    # Poslední (potvrzená) operace zařízení a jeho potvrzený stav: artefakty zůstávají i po roce.
    assert _gc(db, world.tenant)["deleted"] == 0 and len(_artifacts(db, world.tenant.id, key_a)) == 2

    world.product.base_price = Decimal("23.00")            # obsah B: zařízení odmítne, potvrzený zůstává A
    db.commit()
    get_adapter_v2("simulator").set_always_fail(world.hw, True, connection_id=world.cid)
    second = _update(db, world)
    assert _op(db, second.hardware_operation_id).status == "FAILED"
    db.refresh(world.device)
    assert world.device.display_sync_state != "IN_SYNC"
    _age(db, world.tenant.id, 365)
    assert _gc(db, world.tenant)["deleted"] == 0           # A = potvrzený stav, B = poslední pokus + desired obsah
    assert len(_artifacts(db, world.tenant.id)) == 4

    get_adapter_v2("simulator").set_always_fail(world.hw, False, connection_id=world.cid)
    world.product.base_price = Decimal("25.00")            # obsah C potvrzen: A ani B už nikdo nepotřebuje
    db.commit()
    third = _update(db, world)
    assert _op(db, third.hardware_operation_id).status == "CONFIRMED"
    key_c = db.get(ESLRender, third.render_id).rendered_data["render_key"]
    _age(db, world.tenant.id, 365)
    report = _gc(db, world.tenant)
    assert report["deleted"] == 4 and {row.render_key for row in _artifacts(db, world.tenant.id)} == {key_c}
    # Historické operace o odkaz přišly (ON DELETE SET NULL), řádky i audit zůstávají.
    old_operation, render = _op(db, first.hardware_operation_id), db.get(ESLRender, first.render_id)
    db.refresh(render)
    assert (old_operation.wire_artifact_id, old_operation.canonical_artifact_id, render.canonical_artifact_id) == (None, None, None)
    assert old_operation.status == "CONFIRMED" and render.rendered_data["render_key"] == key_a
    assert _op(db, third.hardware_operation_id).wire_artifact_id is not None


def test_gc_task_is_scheduled_and_bounded():
    from celery.schedules import crontab
    from app import worker
    entry = worker.build_beat_schedule("development", False)["gc-rendered-artifacts-hourly"]
    assert (entry["task"], entry["schedule"]) == ("app.worker.gc_rendered_artifacts", crontab(minute="41"))
    assert worker.gc_rendered_artifacts_task.ignore_result is True
    report = worker.gc_rendered_artifacts_task()
    assert report["mode"] == "apply" and report["grace_days"] == 7.0 and report["batches"] <= 20
    assert artifact_service.gc_grace_days() == 7.0


# ======================================================================================== NÁHLED + RBAC

def test_preview_serves_the_artifact_with_etag_and_cache_control(db, world):
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    rows = {row.kind: row for row in _artifacts(db, world.tenant.id)}
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    url = f"/api/esl/{world.device.id}/preview"
    response = client.get(url, headers=headers)
    assert response.status_code == 200 and response.headers["content-type"] == "image/png"
    assert response.headers["etag"] == f'"{rows["CANONICAL"].content_hash}"'
    assert response.headers["cache-control"] == "private, max-age=0, must-revalidate"
    assert hashlib.sha256(response.content).hexdigest() == rows["CANONICAL"].content_hash
    assert content_fingerprint(response.content) == world.device.desired_fingerprint
    # Podmíněný dotaz: 304 bez těla (i se slabým validátorem a více hodnotami).
    for value in (response.headers["etag"], f'W/{response.headers["etag"]}', f'"x", {response.headers["etag"]}'):
        cached = client.get(url, headers={**headers, "If-None-Match": value})
        assert cached.status_code == 304 and cached.content == b"" and cached.headers["etag"] == response.headers["etag"]
    assert client.get(url, headers={**headers, "If-None-Match": '"jiny"'}).status_code == 200
    panel = client.get(url, headers=headers, params={"variant": "panel"})
    assert panel.status_code == 200 and panel.headers["etag"] == f'"{hashlib.sha256(panel.content).hexdigest()}"'
    assert panel.headers["etag"] != response.headers["etag"] and "PANEL" not in rows   # spočítaný na vyžádání, neuložený
    again = client.get(url, headers={**headers, "If-None-Match": panel.headers["etag"]}, params={"variant": "panel"})
    assert again.status_code == 304                        # deterministický: ETag drží i bez uloženého artefaktu
    assert Image.open(io.BytesIO(panel.content)).mode == "P" and panel.headers["x-artifact-kind"] == "PANEL"
    assert client.get(url, headers=headers, params={"variant": "wire"}).status_code == 422
    assert client.get(url).status_code in (401, 403)                             # bez přihlášení nic

    # Po změně ceny náhled ukazuje NOVÝ obsah (jiný ETag); starý ETag už 304 nedostane.
    world.product.base_price = Decimal("27.50")
    db.commit()
    _update(db, world)
    fresh = client.get(url, headers={**headers, "If-None-Match": response.headers["etag"]})
    assert fresh.status_code == 200 and fresh.headers["etag"] != response.headers["etag"]
    assert content_fingerprint(fresh.content) == world.device.desired_fingerprint

    # Detail operace: hash a velikost artefaktů (bez bajtů).
    detail = client.get(f"/api/hardware-operations/{operation.id}", headers=headers).json()
    assert detail["wire_artifact_id"] == str(operation.wire_artifact_id)
    wire, canonical = detail["artifacts"]["wire"], detail["artifacts"]["canonical"]
    assert (wire["content_hash"], wire["size_bytes"]) == (rows["WIRE"].content_hash, rows["WIRE"].size_bytes)
    assert (wire["kind"], wire["encoder_key"], wire["encoder_version"], wire["format"]) == ("WIRE", "simulator.png", "1", "PNG")
    assert (canonical["content_hash"], canonical["kind"]) == (rows["CANONICAL"].content_hash, "CANONICAL")
    assert "data" not in str(detail) and "image_base64" not in str(detail)


def test_preview_is_tenant_and_store_scoped_with_the_same_404(db, world):
    _update(db, world)
    other_tenant = Tenant(name="Cizí", slug=f"cizi-{uuid.uuid4().hex[:8]}")
    other_store = Store(tenant_id=world.tenant.id, name="Jiná prodejna", address="", city="", postal_code="")
    db.add_all([other_tenant, other_store])
    db.commit()
    url = f"/api/esl/{world.device.id}/preview"
    stranger = _auth(_user(db, other_tenant, RoleName.TENANT_ADMIN))
    manager_here = _auth(_user(db, world.tenant, RoleName.STORE_MANAGER, stores=[world.store]))
    manager_elsewhere = _auth(_user(db, world.tenant, RoleName.STORE_MANAGER, stores=[other_store]))
    readonly_elsewhere = _auth(_user(db, world.tenant, RoleName.READ_ONLY, stores=[other_store]))
    assert client.get(url, headers=manager_here).status_code == 200
    bodies = set()
    for headers in (stranger, manager_elsewhere, readonly_elsewhere):
        for params in ({}, {"variant": "panel"}):
            response = client.get(url, headers=headers, params=params)
            assert response.status_code == 404 and "etag" not in response.headers
            bodies.add(response.text)
    missing = client.get(f"/api/esl/{uuid.uuid4()}/preview", headers=manager_here)
    assert missing.status_code == 404 and bodies == {missing.text}               # žádný oracle: všude stejná odpověď
    # Zařízení bez vyrenderovaného obsahu: také 404.
    blank = _business_device(db, world.tenant, store=world.store)
    assert client.get(f"/api/esl/{blank.id}/preview", headers=manager_here).status_code == 404
    # Cizí tenant nevidí ani detail operace s artefakty.
    operation = db.query(HardwareOperation).filter(HardwareOperation.device_id == world.device.id).first()
    assert client.get(f"/api/hardware-operations/{operation.id}", headers=stranger).status_code == 404


# ======================================================================================== PŘÍPRAVA Z REVIEW 2B-9

def _incident(db, tenant, store, entity_type, event_type, *, resolved=False) -> None:
    db.add(SystemEvent(
        tenant_id=tenant.id, timestamp=_now(), event_type=event_type, severity="WARNING", entity_type=entity_type,
        entity_id=str(uuid.uuid4()), store_id=store.id if store is not None else None, message="8A-2B-10 test",
        is_resolved=resolved, resolved_at=_now() if resolved else None))


@pytest.fixture()
def incidents(db, tenant):
    """Prodejny A a B téhož tenantu + cizí tenant; u každé prodejny incidenty zařízení, prodejny i gateway."""
    other = Tenant(name="Cizí", slug=f"cizi-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.flush()
    a, b = (Store(tenant_id=tenant.id, name=name, address="", city="", postal_code="") for name in ("A", "B"))
    foreign = Store(tenant_id=other.id, name="X", address="", city="", postal_code="")
    db.add_all([a, b, foreign])
    db.flush()
    for store, tenant_ in ((a, tenant), (a, tenant), (b, tenant), (foreign, other)):
        _incident(db, tenant_, store, "Gateway", "GATEWAY_OFFLINE")
    _incident(db, tenant, a, "ESLDevice", "UPDATE_FAILED")
    _incident(db, tenant, a, "Store", "STORE_OFFLINE")
    _incident(db, tenant, a, "Gateway", "GATEWAY_DEGRADED", resolved=True)       # vyřešený se nepočítá
    _incident(db, tenant, b, "ESLDevice", "UPDATE_FAILED")
    _incident(db, tenant, None, "Integration", "INTEGRATION_SYNC_FAILED")        # bez prodejny: do souhrnu nepatří
    db.commit()
    store_summary_service.recompute(db)
    roles = {
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "manager": _user(db, tenant, RoleName.STORE_MANAGER, stores=[a]),
        "operator": _user(db, tenant, RoleName.STORE_OPERATOR, stores=[a]),
        "readonly": _user(db, tenant, RoleName.READ_ONLY, stores=[a]),
    }
    return SimpleNamespace(tenant=tenant, a=a, b=b, foreign=foreign, headers={name: _auth(user) for name, user in roles.items()},
                           stranger=_auth(_user(db, other, RoleName.TENANT_ADMIN)))


@pytest.mark.parametrize("role", ["admin", "manager", "operator", "readonly"])
def test_summary_incident_count_equals_the_list_the_role_sees(db, incidents, role):
    headers = incidents.headers[role]

    def listed(store) -> dict:
        response = client.get("/api/dashboard/events/page", headers=headers,
                              params={"status": "open", "store_id": str(store.id), "limit": 200})
        assert response.status_code == 200, response.text
        return response.json()

    summary = client.get(f"/api/stores/{incidents.a.id}/summary", headers=headers)
    assert summary.status_code == 200, summary.text
    body, page = summary.json(), listed(incidents.a)
    assert body["open_incidents"] == page["total"] == len(body["incidents"]) == 4   # 2 gateway + zařízení + prodejna
    assert sorted(event["entity_type"] for event in page["items"]) == ["ESLDevice", "Gateway", "Gateway", "Store"]
    assert {event["id"] for event in body["incidents"]} == {event["id"] for event in page["items"]}
    # Seznam prodejen nese stejné číslo.
    rows = client.get("/api/stores/summary", headers=headers).json()["items"]
    mine = {row["store_id"]: row["open_incidents"] for row in rows}
    assert mine[str(incidents.a.id)] == 4
    if role == "admin":
        assert mine[str(incidents.b.id)] == listed(incidents.b)["total"] == 2
    else:
        # Cizí prodejna téhož tenantu: 0 řádků, žádný 403/404 (nejde zjistit, zda tam incidenty jsou).
        assert str(incidents.b.id) not in mine
        assert (listed(incidents.b)["total"], listed(incidents.b)["items"]) == (0, [])
    # Cizí tenant: 0 řádků pro každou roli.
    assert (listed(incidents.foreign)["total"], listed(incidents.foreign)["items"]) == (0, [])
    everything = client.get("/api/dashboard/events/page", headers=headers, params={"status": "open", "limit": 200}).json()
    assert all(event["store_id"] != str(incidents.foreign.id) for event in everything["items"])


def test_gateway_incident_without_store_stays_hidden_from_store_roles(db, incidents):
    _incident(db, incidents.tenant, None, "Gateway", "GATEWAY_OFFLINE")
    db.commit()
    seen = client.get("/api/dashboard/events/page", headers=incidents.headers["manager"],
                      params={"status": "open", "entity_type": "Gateway", "limit": 200}).json()
    assert seen["total"] == 2 and {event["store_id"] for event in seen["items"]} == {str(incidents.a.id)}


def test_new_store_has_a_summary_row_immediately(db, tenant):
    admin = _auth(_user(db, tenant, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", headers=admin, json={"name": f"Nová {uuid.uuid4().hex[:6]}", "address": "", "city": "",
                                                              "postal_code": ""})
    assert created.status_code in (200, 201), created.text
    store_id = created.json()["id"]
    row = db.execute(select(StoreOperationalSummary).where(StoreOperationalSummary.store_id == uuid.UUID(store_id))).scalar_one()
    assert (row.tenant_id, row.store_health, row.device_total, row.open_incidents) == (tenant.id, "UNKNOWN", 0, 0)
    listed = client.get("/api/stores/summary", headers=admin).json()             # bez čekání na přepočet
    assert store_id in {item["store_id"] for item in listed["items"]}
    detail = client.get(f"/api/stores/{store_id}/summary", headers=admin).json()
    assert detail["store_health"] == "UNKNOWN" and detail["device_total"] == 0
    # Přepočet řádek převezme (přepíše), nesmaže ho a nezdvojí.
    first_computed = row.computed_at
    store_summary_service.recompute(db)
    rows = db.execute(select(StoreOperationalSummary).where(StoreOperationalSummary.store_id == uuid.UUID(store_id))
                      .execution_options(populate_existing=True)).scalars().all()
    assert len(rows) == 1 and rows[0].computed_at >= first_computed
    # Řádek založený BĚHEM přepočtu (novější než jeho `now`) úklid přepočtu nesmaže.
    later = Store(tenant_id=tenant.id, name="Později", address="", city="", postal_code="")
    db.add(later)
    db.flush()
    store_summary_service.ensure_store_row(db, tenant.id, later.id, now=_now() + timedelta(seconds=30))
    db.commit()
    store_summary_service.recompute(db, now=_now() - timedelta(seconds=5))
    assert db.execute(select(StoreOperationalSummary).where(StoreOperationalSummary.store_id == later.id)).scalar_one_or_none() is not None


def test_sql_cost_is_zero_on_memory_hit_one_on_db_hit_two_on_miss(db, fleet):
    """Cena hot path proti stavu před 2B-10: +0 SQL při zásahu paměti, +1 při zásahu DB, +2 při skutečném miss."""
    from app.services.esl_update_service import process_update_job
    _update_fleet(db, fleet)
    fleet.product.base_price = Decimal("26.00")
    db.commit()
    artifact_service.forget()
    artifact_service.STATS.reset()
    same_profile = fleet.device_ids[0::2]                 # zařízení se stejným render profilem = stejný obsah
    # 8A-SCALE-1F: nápověda režimu prodejen (TTL STORE_MODE_CACHE_SECONDS = 5 s) se načetla už v _update_fleet,
    # které trvá ~5 s; její obnova pak padala náhodně do některého měřeného okna (+1 SQL, které s cenou renderu
    # nesouvisí). Obnovit ji těsně před měřením — měření trvá desetiny sekundy, takže je deterministické.
    store_mode_lookup.load_non_live(db)
    db.rollback()

    def cost(device_id) -> int:
        job = create_update_job(db, tenant_id=fleet.tenant.id, device_ids=[device_id], requested_by=None, reason="TEST")
        with SqlLog() as sql:
            process_update_job(db, job)
        db.rollback()
        state = db.execute(text("SELECT display_sync_state FROM esl_devices WHERE id = :id"), {"id": device_id}).scalar()
        db.rollback()
        assert state == "IN_SYNC"
        return len(sql.statements)

    miss = cost(same_profile[0])                          # obsah ještě neexistuje: render
    assert (artifact_service.STATS.renders, artifact_service.STATS.db_hits, artifact_service.STATS.memory_hits) == (1, 0, 0)
    memory_hit = cost(same_profile[1])
    assert (artifact_service.STATS.renders, artifact_service.STATS.memory_hits) == (1, 1)
    artifact_service.forget()                             # "jiný proces": obsah je jen v DB
    db_hit = cost(same_profile[2])
    assert (artifact_service.STATS.renders, artifact_service.STATS.db_hits) == (1, 1)
    assert cost(same_profile[3]) == memory_hit            # a dál zase bez SQL navíc
    assert (db_hit - memory_hit, miss - memory_hit) == (1, 2), (memory_hit, db_hit, miss)
