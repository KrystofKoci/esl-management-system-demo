"""
8A-2B-5 — desired / confirmed stav displeje a potvrzení otiskem.

OTISK · STAVOVÝ MODEL · ÚROVNĚ POTVRZENÍ · DB OBRANA · UPDATE TOK · SIMULÁTOR · POLL · KOMPATIBILITA ·
POŽADOVANÁ ÚROVEŇ CONNECTION · BOOTSTRAP · STATICKÁ POJISTKA (cena není pravda o synchronizaci)

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b5_display_state.py -v`
"""
import ast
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
from sqlalchemy import event, text
from sqlalchemy.exc import IntegrityError

from adapter_conformance import content_image, fingerprint_of
from app.adapters.esl import registry as v1_registry
from app.adapters.esl import simulator as simulator_module
from app.db.session import SessionLocal, engine
from app.hardware import compat
from app.hardware.content_fingerprint import content_fingerprint
from app.hardware.contracts import (
    AdapterDescriptor, ConfirmationLevel, ContentEvidence, EncodedPayload, ESLAdapterV2, OperationKind, OutcomeClass,
    ProviderCapabilities, QueryResult, SubmitOutcome,
)
from app.hardware.display_state import (
    CONFIRMATION_LEVELS, DISPLAY_SYNC_STATES, DisplaySyncState, apply_confirmation_evidence, apply_missing_evidence,
    apply_submit_outcome, effective_required_level, legacy_sync_status, level_satisfies, mark_desired_unresolvable,
    mark_submit_interrupted, parse_required_confirmation_level, set_desired_content,
)
from app.hardware.registry import get_adapter_v2, register_adapter
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLRender, ESLStatus, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.hardware import ESLProviderConnection
from app.services import hardware_admin_service
from app.services.display_state_service import bootstrap_display_state, display_state_report, find_false_in_sync
from app.services.esl_update_service import confirm_device_state, create_update_job, process_job_item
from app.worker import poll_one_device
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
_APP = Path(__file__).resolve().parents[1] / "app"
NOW = datetime(2026, 10, 5, 12, 0, tzinfo=timezone.utc)
A, B, C = "a" * 64, "b" * 64, "c" * 64
DISPLAY, DEVICE_ACK, PROVIDER = (ConfirmationLevel.DISPLAY_CONFIRMED, ConfirmationLevel.DEVICE_ACKNOWLEDGED,
                                 ConfirmationLevel.PROVIDER_ACCEPTED)


def _sim():
    return get_adapter_v2("simulator")


# =================================================================================== OTISK

def _png(color=(255, 255, 255), *, compress_level=6, mode="RGB") -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (296, 128), color).convert(mode).save(buffer, format="PNG", compress_level=compress_level)
    return buffer.getvalue()


def test_fingerprint_is_deterministic_sha256_hex():
    image = _png((10, 20, 30))
    first = content_fingerprint(image)
    assert first == content_fingerprint(bytes(image)) and len(first) == 64 and int(first, 16) >= 0
    assert first != hashlib.sha256(image).hexdigest()  # prostor jádra, ne checksum bajtů


def test_fingerprint_is_stable_across_processes():
    """Žádný Python hash(), žádná hodnota vázaná na proces: nový interpret spočítá totéž."""
    script = ("import sys; from app.hardware.content_fingerprint import content_fingerprint;"
              "print(content_fingerprint(sys.stdin.buffer.read()))")
    output = subprocess.run([sys.executable, "-c", script], input=_png((1, 2, 3)), capture_output=True, check=True,
                            cwd=str(_APP.parent))
    assert output.stdout.decode().strip() == content_fingerprint(_png((1, 2, 3)))


def test_fingerprint_ignores_png_encoding_but_not_pixels():
    """Stejný obraz jinak zakódovaný (jiná komprese) = stejný otisk; jiný pixel = jiný otisk."""
    fast, small = _png((200, 0, 0), compress_level=1), _png((200, 0, 0), compress_level=9)
    assert fast != small and content_fingerprint(fast) == content_fingerprint(small)
    assert content_fingerprint(_png((200, 0, 0))) != content_fingerprint(_png((201, 0, 0)))
    wide = io.BytesIO()
    Image.new("RGB", (128, 296), (200, 0, 0)).save(wide, format="PNG")
    assert content_fingerprint(wide.getvalue()) != content_fingerprint(_png((200, 0, 0)))  # rozměry jsou obsah


def test_fingerprint_of_undecodable_content_is_deterministic_and_separate():
    raw = b"SIMULATED-READBACK-MISMATCH"
    assert content_fingerprint(raw) == content_fingerprint(raw) != content_fingerprint(raw + b"!")
    assert content_fingerprint(raw) != hashlib.sha256(raw).hexdigest()


# ========================================================================== STAVOVÝ MODEL

def _dev(**overrides):
    values = dict(desired_fingerprint=None, desired_version=0, desired_changed_at=None, confirmed_fingerprint=None,
                  confirmed_at=None, confirmation_level="NONE", display_sync_state="UNKNOWN",
                  desired_price=None, actual_price=None)
    return SimpleNamespace(**{**values, **overrides})


def _outcome(outcome_class, level=ConfirmationLevel.NONE):
    error = None if outcome_class in (OutcomeClass.ACCEPTED, OutcomeClass.CONFIRMED) else "E"
    return SubmitOutcome("r", outcome_class, confirmation_level=level, error_code=error)


def _evidence(device, fingerprint, level=DISPLAY, required=DISPLAY, **kwargs):
    apply_confirmation_evidence(device, fingerprint=fingerprint, level=level, required=required, observed_at=NOW, **kwargs)


def _synced(fingerprint=A):
    device = _dev()
    set_desired_content(device, fingerprint, required=DISPLAY, now=NOW)
    _evidence(device, fingerprint)
    assert device.display_sync_state == "IN_SYNC"
    return device


def test_vocabularies_are_the_approved_ones():
    assert DISPLAY_SYNC_STATES == ("IN_SYNC", "PENDING", "UNCONFIRMED", "DRIFT", "FAILED", "UNKNOWN")
    assert CONFIRMATION_LEVELS == ("NONE", "PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED")


def test_initial_state_is_unknown_and_evidence_alone_stays_unknown():
    device = _dev()
    assert (device.display_sync_state, device.desired_version) == ("UNKNOWN", 0)
    _evidence(device, A)  # víme, co displej zobrazuje, ale ne, co má zobrazovat
    assert (device.display_sync_state, device.confirmed_fingerprint, device.confirmation_level) == ("UNKNOWN", A, "DISPLAY_CONFIRMED")


def test_new_desired_content_is_pending_and_bumps_version_once():
    device = _dev()
    assert set_desired_content(device, A, required=DISPLAY, now=NOW) is True
    assert (device.display_sync_state, device.desired_fingerprint, device.desired_version, device.desired_changed_at) == (
        "PENDING", A, 1, NOW)


def test_same_content_changes_nothing_at_all():
    """Retry / requeue / opakovaný render téhož obsahu: žádná verze, žádný čas, žádný zásah do stavu."""
    for state in ("PENDING", "UNCONFIRMED", "FAILED", "IN_SYNC"):
        device = _dev(desired_fingerprint=A, desired_version=4, desired_changed_at=NOW, display_sync_state=state,
                      confirmed_fingerprint=A if state == "IN_SYNC" else None)
        for _ in range(3):
            assert set_desired_content(device, A, required=DISPLAY, now=NOW + timedelta(hours=1)) is False
        assert (device.desired_version, device.desired_changed_at, device.display_sync_state) == (4, NOW, state)


def test_sequential_different_content_is_monotonic():
    device = _dev()
    for expected, fingerprint in enumerate((A, B, C, A), start=1):
        set_desired_content(device, fingerprint, required=DISPLAY, now=NOW)
        assert device.desired_version == expected


def test_accepted_without_sufficient_evidence_is_unconfirmed():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.ACCEPTED, DEVICE_ACK), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    # Přijetí není potvrzení: confirmed_* se nezapsalo.
    assert (device.display_sync_state, device.confirmed_fingerprint, device.confirmed_at, device.confirmation_level) == (
        "UNCONFIRMED", None, None, "NONE")


@pytest.mark.parametrize("outcome_class", [
    OutcomeClass.REJECTED_PERMANENT, OutcomeClass.REJECTED_TRANSIENT, OutcomeClass.RATE_LIMITED, OutcomeClass.AUTH_FAILED,
    OutcomeClass.UNREACHABLE,
])
def test_definitive_submit_failures_are_failed(outcome_class):
    device = _synced(A)
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(outcome_class), submitted_fingerprint=B, required=DISPLAY, now=NOW)
    assert (device.display_sync_state, device.confirmed_fingerprint, device.confirmation_level) == ("FAILED", A, "DISPLAY_CONFIRMED")


def test_unknown_outcome_is_unconfirmed_not_failed():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.UNKNOWN_OUTCOME), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    assert device.display_sync_state == "UNCONFIRMED"


def test_submit_result_for_superseded_content_is_ignored():
    device = _dev()
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.REJECTED_PERMANENT), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    assert device.display_sync_state == "PENDING"


@pytest.mark.parametrize("required", [level for level in ConfirmationLevel if level is not ConfirmationLevel.NONE])
@pytest.mark.parametrize("level", list(ConfirmationLevel))
def test_in_sync_requires_matching_fingerprint_and_sufficient_level(level, required):
    device = _dev()
    set_desired_content(device, A, required=required, now=NOW)
    _evidence(device, A, level=level, required=required)
    expected = "IN_SYNC" if level.rank >= required.rank else "UNCONFIRMED"
    assert (device.display_sync_state, device.confirmation_level, device.confirmed_fingerprint) == (expected, level.value, A)


def test_matching_fingerprint_below_required_level_is_unconfirmed():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    _evidence(device, A, level=PROVIDER, required=DISPLAY)
    assert (device.display_sync_state, device.confirmation_level) == ("UNCONFIRMED", "PROVIDER_ACCEPTED")


def test_explicitly_lowered_requirement_accepts_provider_level_evidence():
    """Vědomě snížená politika: přijetí providerem je pro tuto connection dostatečný důkaz o ODESLANÉM obsahu."""
    device = _dev()
    set_desired_content(device, A, required=PROVIDER, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.ACCEPTED, PROVIDER), submitted_fingerprint=A, required=PROVIDER, now=NOW)
    assert (device.display_sync_state, device.confirmed_fingerprint, device.confirmation_level, device.confirmed_at) == (
        "IN_SYNC", A, "PROVIDER_ACCEPTED", NOW)
    # Tentýž důkaz pod výchozí politikou nestačí.
    strict = _dev()
    set_desired_content(strict, A, required=DISPLAY, now=NOW)
    apply_submit_outcome(strict, _outcome(OutcomeClass.ACCEPTED, PROVIDER), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    assert (strict.display_sync_state, strict.confirmed_fingerprint) == ("UNCONFIRMED", None)


def test_comparable_mismatch_is_drift():
    device = _dev()
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    _evidence(device, A)
    assert (device.display_sync_state, device.confirmed_fingerprint) == ("DRIFT", A)


def test_mismatch_while_device_reports_pending_update_is_unconfirmed():
    device = _dev()
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    _evidence(device, A, pending=True)
    assert device.display_sync_state == "UNCONFIRMED"
    _evidence(device, B)  # displej dokreslil
    assert device.display_sync_state == "IN_SYNC"


def test_desired_change_after_old_confirmation_is_not_in_sync():
    device = _synced(A)
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    assert (device.display_sync_state, device.confirmed_fingerprint) == ("PENDING", A)
    _evidence(device, A)  # hardware dál hlásí A
    assert device.display_sync_state == "DRIFT"
    _evidence(device, B)
    assert device.display_sync_state == "IN_SYNC"


def test_late_confirmation_of_old_content_is_drift_never_in_sync():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.ACCEPTED, DEVICE_ACK), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    _evidence(device, A)  # opožděné potvrzení A
    assert (device.desired_fingerprint, device.confirmed_fingerprint, device.display_sync_state) == (B, A, "DRIFT")


def test_desired_returning_to_confirmed_content_is_in_sync_without_resend():
    device = _synced(A)
    set_desired_content(device, B, required=DISPLAY, now=NOW)   # nikdy neodesláno
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    assert (device.display_sync_state, device.desired_version) == ("IN_SYNC", 3)


def test_desired_returning_after_ambiguous_submit_stays_unconfirmed():
    """B mohlo být přijato a starý důkaz o A už nemusí platit — IN_SYNC až po čerstvém readbacku."""
    device = _synced(A)
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.ACCEPTED, DEVICE_ACK), submitted_fingerprint=B, required=DISPLAY, now=NOW)
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    assert device.display_sync_state == "UNCONFIRMED"
    _evidence(device, A)
    assert device.display_sync_state == "IN_SYNC"


def test_new_desired_after_failed_resets_to_pending():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.UNREACHABLE), submitted_fingerprint=A, required=DISPLAY, now=NOW)
    assert device.display_sync_state == "FAILED"
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    assert device.display_sync_state == "PENDING"


def test_confirmation_of_current_desired_supersedes_failed_but_old_content_does_not():
    device = _synced(A)
    set_desired_content(device, B, required=DISPLAY, now=NOW)
    apply_submit_outcome(device, _outcome(OutcomeClass.REJECTED_PERMANENT), submitted_fingerprint=B, required=DISPLAY, now=NOW)
    _evidence(device, A)  # starý obsah na displeji selhání jen potvrzuje
    assert device.display_sync_state == "FAILED"
    _evidence(device, B)
    assert device.display_sync_state == "IN_SYNC"


def test_unresolvable_desired_drops_the_old_intent():
    device = _synced(A)
    assert mark_desired_unresolvable(device, now=NOW) is True
    assert (device.desired_fingerprint, device.desired_version, device.display_sync_state) == (None, 2, "FAILED")
    assert mark_desired_unresolvable(device, now=NOW) is False and device.desired_version == 2  # opakovaný pokus
    _evidence(device, A)  # displej dál ukazuje starý obsah — pořád to není IN_SYNC
    assert device.display_sync_state == "FAILED"
    set_desired_content(device, A, required=DISPLAY, now=NOW)  # render zase jde a displej ho už zobrazuje
    assert (device.display_sync_state, device.desired_version) == ("IN_SYNC", 3)


def test_interrupted_submit_is_unconfirmed():
    device = _dev()
    set_desired_content(device, A, required=DISPLAY, now=NOW)
    mark_submit_interrupted(device)
    assert device.display_sync_state == "UNCONFIRMED"


def test_missing_evidence_demotes_only_readback_based_in_sync():
    readback = _synced(A)
    apply_missing_evidence(readback)
    assert (readback.display_sync_state, readback.confirmed_fingerprint) == ("UNCONFIRMED", A)  # nic se nemaže
    accepted = _dev()
    set_desired_content(accepted, A, required=PROVIDER, now=NOW)
    apply_submit_outcome(accepted, _outcome(OutcomeClass.ACCEPTED, PROVIDER), submitted_fingerprint=A, required=PROVIDER, now=NOW)
    apply_missing_evidence(accepted)  # výrobce bez readbacku: IN_SYNC stojí na výslovně povolené úrovni
    assert accepted.display_sync_state == "IN_SYNC"
    drift = _dev()
    set_desired_content(drift, B, required=DISPLAY, now=NOW)
    _evidence(drift, A)
    apply_missing_evidence(drift)
    assert drift.display_sync_state == "DRIFT"


def test_price_fields_have_no_influence_on_the_state_model():
    """D + E matice: rovné ceny nezachrání neshodu obsahu; různé ceny nezkazí shodu obsahu."""
    equal_prices = _dev(desired_price=10.0, actual_price=10.0)
    set_desired_content(equal_prices, B, required=DISPLAY, now=NOW)
    _evidence(equal_prices, A)
    assert equal_prices.display_sync_state == "DRIFT"
    different_prices = _dev(desired_price=10.0, actual_price=99.0)
    set_desired_content(different_prices, A, required=DISPLAY, now=NOW)
    _evidence(different_prices, A)
    assert different_prices.display_sync_state == "IN_SYNC"


def test_confirmation_level_ordering_and_threshold():
    ordered = [ConfirmationLevel(value) for value in CONFIRMATION_LEVELS]
    assert [level.rank for level in ordered] == [0, 1, 2, 3, 4]
    for level in ordered:
        for required in ordered:
            assert level_satisfies(level, required) is (level.rank >= required.rank)
            assert level_satisfies(level.value, required) is (level.rank >= required.rank)
    assert level_satisfies("BOGUS", ConfirmationLevel.PROVIDER_ACCEPTED) is False
    assert level_satisfies(None, ConfirmationLevel.PROVIDER_ACCEPTED) is False


def test_required_level_default_is_fail_safe():
    assert effective_required_level(None) is DISPLAY
    assert effective_required_level("BOGUS") is DISPLAY and effective_required_level("NONE") is DISPLAY
    assert effective_required_level("") is DISPLAY
    assert effective_required_level("PROVIDER_ACCEPTED") is PROVIDER
    assert effective_required_level("DEVICE_ACKNOWLEDGED") is DEVICE_ACK
    for bad in ("BOGUS", "NONE", "display_confirmed", ""):
        with pytest.raises(ValueError):
            parse_required_confirmation_level(bad)


def test_legacy_projection_only_in_sync_maps_to_in_sync():
    assert {state: legacy_sync_status(state) for state in DISPLAY_SYNC_STATES} == {
        "IN_SYNC": "IN_SYNC", "UNKNOWN": "UNKNOWN", "PENDING": "OUT_OF_SYNC", "UNCONFIRMED": "OUT_OF_SYNC",
        "DRIFT": "OUT_OF_SYNC", "FAILED": "OUT_OF_SYNC",
    }


# ============================================================================== DB OBRANA

def test_new_device_row_has_the_conservative_defaults(db, tenant, store):
    device = _business_device(db, tenant, store=store)
    row = db.execute(text(
        "SELECT desired_fingerprint, desired_version, desired_changed_at, confirmed_fingerprint, confirmed_at,"
        " confirmation_level, display_sync_state FROM esl_devices WHERE id = :id"), {"id": device.id}).one()
    assert tuple(row) == (None, 0, None, None, None, "NONE", "UNKNOWN")


@pytest.mark.parametrize("assignment, constraint", [
    ("desired_version = -1", "ck_esl_devices_desired_version_non_negative"),
    ("confirmation_level = 'SURELY'", "ck_esl_devices_confirmation_level"),
    ("display_sync_state = 'SYNCED'", "ck_esl_devices_display_sync_state"),
    ("display_sync_state = 'IN_SYNC'", "ck_esl_devices_in_sync_requires_matching_fingerprints"),
    (f"display_sync_state = 'IN_SYNC', desired_fingerprint = '{A}'", "ck_esl_devices_in_sync_requires_matching_fingerprints"),
    (f"display_sync_state = 'IN_SYNC', desired_fingerprint = '{A}', confirmed_fingerprint = '{B}', confirmed_at = now()",
     "ck_esl_devices_in_sync_requires_matching_fingerprints"),
    (f"display_sync_state = 'DRIFT', desired_fingerprint = '{A}', confirmed_fingerprint = '{A}', confirmed_at = now()",
     "ck_esl_devices_drift_requires_differing_fingerprints"),
    (f"display_sync_state = 'DRIFT', desired_fingerprint = '{A}'", "ck_esl_devices_drift_requires_differing_fingerprints"),
    (f"confirmed_fingerprint = '{A}'", "ck_esl_devices_confirmed_evidence_complete"),
    ("confirmed_at = now()", "ck_esl_devices_confirmed_evidence_complete"),
])
def test_database_rejects_invalid_display_state(db, tenant, store, assignment, constraint):
    device = _business_device(db, tenant, store=store)
    with pytest.raises(IntegrityError) as error:
        db.execute(text(f"UPDATE esl_devices SET {assignment} WHERE id = :id"), {"id": device.id})
    db.rollback()
    assert constraint in str(error.value)


@pytest.mark.parametrize("assignment", [
    f"display_sync_state = 'IN_SYNC', desired_fingerprint = '{A}', confirmed_fingerprint = '{A}', confirmed_at = now(),"
    " confirmation_level = 'DISPLAY_CONFIRMED'",
    f"display_sync_state = 'DRIFT', desired_fingerprint = '{A}', confirmed_fingerprint = '{B}', confirmed_at = now()",
    f"display_sync_state = 'PENDING', desired_fingerprint = '{A}', desired_version = 1",
    f"display_sync_state = 'UNCONFIRMED', desired_fingerprint = '{A}', confirmed_fingerprint = '{A}', confirmed_at = now(),"
    " confirmation_level = 'PROVIDER_ACCEPTED'",
    "display_sync_state = 'FAILED'",  # nevyřešitelný desired obsah
    f"display_sync_state = 'UNKNOWN', confirmed_fingerprint = '{A}', confirmed_at = now(), confirmation_level = 'DISPLAY_CONFIRMED'",
])
def test_database_accepts_every_legitimate_state(db, tenant, store, assignment):
    device = _business_device(db, tenant, store=store)
    db.execute(text(f"UPDATE esl_devices SET {assignment} WHERE id = :id"), {"id": device.id})
    db.commit()


def test_database_restricts_required_confirmation_level_vocabulary(db, tenant):
    connection = ESLProviderConnection(tenant_id=tenant.id, name=f"c-{uuid.uuid4().hex[:8]}", adapter_key="simulator",
                                       connection_mode="SIMULATED")
    db.add(connection)
    db.commit()
    for bad in ("NONE", "BOGUS"):
        with pytest.raises(IntegrityError):
            db.execute(text("UPDATE esl_provider_connections SET required_confirmation_level = :v WHERE id = :id"),
                       {"v": bad, "id": connection.id})
        db.rollback()
    for good in (None, "PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED"):
        db.execute(text("UPDATE esl_provider_connections SET required_confirmation_level = :v WHERE id = :id"),
                   {"v": good, "id": connection.id})
        db.commit()


# ============================================================================== UPDATE TOK

@pytest.fixture()
def world(db, tenant, store):
    """Zařízení v prodejně s produktem a BASIC šablonou + druhá (CUSTOM) šablona pro změnu obsahu beze změny ceny."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    alternative, _versions = _template(db, tenant, "ALT", TemplateRole.CUSTOM.value)
    product = _product(db, tenant, base_price=Decimal("20.00"), name="Mléko")
    device = _business_device(db, tenant, product=product, store=store)
    world = SimpleNamespace(tenant=tenant, store=store, product=product, device=device, alternative=alternative,
                            hw=device.hardware_id, cid=device.provider_connection_id)
    yield world
    _sim().clear_failure_injection(world.hw, connection_id=world.cid)
    _sim().set_online(world.hw, True, connection_id=world.cid)
    _sim().set_apply_probability(world.hw, 1.0, connection_id=world.cid)


def _update(db, world) -> ESLUpdateJobItem:
    """Jeden pokus o aktualizaci přesně produkční funkcí (bez automatického retry)."""
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(world.device)
    return item


def _poll(db, world) -> ESLDevice:
    db.rollback()
    poll_one_device(db, world.tenant.id, world.device.id, {})
    db.refresh(world.device)
    return world.device


def _readback(db, world) -> ESLDevice:
    """Jen krok readbacku z pollu / refresh-status — bez navazující automatické opravy (recovery job)."""
    db.rollback()
    device = db.query(ESLDevice).filter(ESLDevice.id == world.device.id).populate_existing().with_for_update().one()
    confirm_device_state(db, device)
    db.commit()
    db.refresh(world.device)
    return world.device


def _change_content_keeping_price(db, world) -> None:
    """Jiná šablona, stejný produkt a cena -> jiný obsah displeje při identické desired_price."""
    world.device.assigned_template_id = world.alternative.id
    db.commit()


def _snapshot(device) -> tuple:
    return (device.desired_fingerprint, device.desired_version, device.desired_changed_at)


def test_normal_update_ends_in_sync_on_fingerprint_evidence(db, world):
    item = _update(db, world)
    device = world.device
    assert item.status == JobStatus.SUCCESS
    assert device.display_sync_state == "IN_SYNC" and device.desired_version == 1
    assert device.desired_fingerprint == device.confirmed_fingerprint and len(device.desired_fingerprint) == 64
    assert device.confirmation_level == "DISPLAY_CONFIRMED" and device.confirmed_at is not None
    assert device.desired_changed_at is not None
    # Kompatibilní projekce.
    assert (device.sync_status, device.desired_price, device.actual_price) == (SyncStatus.IN_SYNC, 20.0, 20.0)
    # Otisk je otisk OBSAHU, který se odeslal — ne otisk rozhodnutí, ne checksum bajtů.
    render = db.query(ESLRender).filter(ESLRender.id == item.render_id).one()
    # 8A-2B-10: obraz je v rendered_artifacts (kanonický artefakt renderu), ne v esl_renders.image_base64.
    from app.services import artifact_service
    assert render.image_base64 is None
    image = artifact_service.artifact_bytes(db, device.tenant_id, render.canonical_artifact_id)
    assert device.desired_fingerprint == content_fingerprint(image)
    assert device.desired_fingerprint not in (device.applied_fingerprint, hashlib.sha256(image).hexdigest())


def test_same_content_reprocessing_does_not_churn_the_version(db, world):
    _update(db, world)
    before = _snapshot(world.device)
    for _ in range(3):
        assert _update(db, world).status == JobStatus.SUCCESS
        assert _snapshot(world.device) == before and world.device.display_sync_state == "IN_SYNC"


def test_same_price_different_content_is_detected_and_not_in_sync_until_confirmed(db, world):
    _update(db, world)
    old = _snapshot(world.device)
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)  # přijme, ale nevykreslí
    _change_content_keeping_price(db, world)

    item = _update(db, world)
    device = world.device

    assert item.status == JobStatus.SUCCESS  # příkaz přijat — to NENÍ potvrzení displeje
    assert device.desired_fingerprint != old[0] and device.desired_version == old[1] + 1
    assert device.desired_changed_at > old[2]
    assert (device.desired_price, device.actual_price) == (20.0, 20.0)  # cena se nezměnila...
    assert device.display_sync_state == "UNCONFIRMED" and device.sync_status == SyncStatus.OUT_OF_SYNC  # ...a přesto ne IN_SYNC
    assert device.confirmed_fingerprint == old[0]

    _sim().force_apply_pending(world.hw, connection_id=world.cid)
    assert _poll(db, world).display_sync_state == "IN_SYNC"
    assert world.device.confirmed_fingerprint == world.device.desired_fingerprint
    assert world.device.sync_status == SyncStatus.IN_SYNC


def test_price_change_naturally_changes_the_fingerprint(db, world):
    _update(db, world)
    old = _snapshot(world.device)
    world.product.base_price = Decimal("21.00")
    db.commit()
    _update(db, world)
    assert world.device.desired_fingerprint != old[0] and world.device.desired_version == old[1] + 1
    assert (world.device.display_sync_state, world.device.actual_price) == ("IN_SYNC", 21.0)


def test_product_name_change_with_same_price_changes_content(db, tenant, store):
    """Název produktu je obsah. Rozhodovací otisk (applied_fingerprint) ho nevidí, otisk obsahu ano."""
    template, versions = _template(db, tenant, "NAME", TemplateRole.BASIC.value)
    versions[1].elements = [*versions[1].elements, {
        "type": "TEXT", "x": 5, "y": 80, "width": 250, "height": 20, "font": "default", "size": 12, "alignment": "left",
        "data_binding": "PRODUCT_NAME", "visibility_condition": None, "static_text": None}]
    db.commit()
    product = _product(db, tenant, base_price=Decimal("9.90"), name="Rohlík")
    world = SimpleNamespace(tenant=tenant, device=_business_device(db, tenant, product=product, store=store))
    _update(db, world)
    before, decision = _snapshot(world.device), world.device.applied_fingerprint
    product.name = "Rohlík tukový"
    db.commit()
    _update(db, world)
    assert world.device.applied_fingerprint == decision            # obchodní rozhodnutí je stejné
    assert world.device.desired_fingerprint != before[0] and world.device.desired_version == 2
    assert world.device.display_sync_state == "IN_SYNC" and world.device.desired_price == 9.9


def test_job_success_does_not_mean_display_confirmed(db, world):
    _update(db, world)
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)
    world.product.base_price = Decimal("22.00")
    db.commit()
    item = _update(db, world)
    assert item.status == JobStatus.SUCCESS and item.completed_at is not None
    assert world.device.display_sync_state == "UNCONFIRMED" and world.device.sync_status == SyncStatus.OUT_OF_SYNC
    assert (world.device.desired_price, world.device.actual_price) == (22.0, 20.0)  # cena naposledy POTVRZENÉHO obsahu


def test_update_sets_desired_before_the_adapter_is_called(db, world, monkeypatch):
    seen = {}
    real_submit = simulator_module.SimulatorAdapter.submit

    def spying_submit(self, context, requests):
        (request,) = requests
        with SessionLocal() as other:  # 8A-2B-6: desired stav je v okamžiku odeslání už COMMITNUTÝ
            device = other.get(ESLDevice, world.device.id)
            seen["state"] = (device.desired_fingerprint, device.desired_version, device.display_sync_state)
        seen["fingerprint"] = request.content_fingerprint
        seen["labels"] = (dict(request.content_attributes), dict(request.parameters))
        return real_submit(self, context, requests)

    monkeypatch.setattr(simulator_module.SimulatorAdapter, "submit", spying_submit)
    _update(db, world)
    fingerprint, version, state = seen["state"]
    assert fingerprint == seen["fingerprint"] == world.device.desired_fingerprint and (version, state) == (1, "PENDING")
    assert seen["labels"] == ({}, {})  # žádná cena ani jiný popisek obsahu


def test_unresolvable_render_marks_failed_and_drops_old_intent(db, world):
    _update(db, world)
    assert world.device.display_sync_state == "IN_SYNC"
    db.execute(text("UPDATE esl_templates SET is_active = false WHERE tenant_id = :t"), {"t": world.tenant.id})
    db.commit()

    first = _update(db, world)
    assert first.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert (world.device.display_sync_state, world.device.desired_fingerprint, world.device.desired_version) == ("FAILED", None, 2)
    _update(db, world)
    assert world.device.desired_version == 2  # opakovaná stejná chyba verzi nezvedá
    assert _poll(db, world).display_sync_state == "FAILED"  # starý obsah na displeji není IN_SYNC
    assert world.device.sync_status == SyncStatus.OUT_OF_SYNC


def test_unexpected_error_after_submit_started_is_unconfirmed(db, world, monkeypatch):
    def boom(*_args, **_kwargs):
        raise RuntimeError("adapter crashed mid-call")

    _update(db, world)
    assert (world.device.display_sync_state, world.device.sync_status) == ("IN_SYNC", SyncStatus.IN_SYNC)
    confirmed = world.device.confirmed_fingerprint
    world.product.base_price = Decimal("24.00")
    db.commit()
    monkeypatch.setattr(simulator_module.SimulatorAdapter, "submit", boom)
    item = _update(db, world)
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    # 8A-2B-6: výjimka uprostřed odeslání = nejistý výsledek -> hned ověřeno dotazem. Readback doložil,
    # že displej drží starý obsah (DRIFT); bez dosažitelného zařízení by stav zůstal UNCONFIRMED.
    assert (world.device.display_sync_state, world.device.desired_version) == ("DRIFT", 2)
    assert world.device.desired_fingerprint not in (None, confirmed) and world.device.confirmed_fingerprint == confirmed
    assert world.device.sync_status == SyncStatus.OUT_OF_SYNC  # kompatibilní pole nezůstalo IN_SYNC


# =============================================================================== SIMULÁTOR

def test_delayed_confirmation_pending_unconfirmed_in_sync_without_price_change(db, world, monkeypatch):
    _update(db, world)
    clock = [datetime.now(timezone.utc)]
    monkeypatch.setattr(simulator_module, "_utcnow", lambda: clock[0])
    _sim().set_confirm_delay(world.hw, 30, connection_id=world.cid)
    _change_content_keeping_price(db, world)
    seen = {}
    real_submit = simulator_module.SimulatorAdapter.submit

    def spying_submit(self, context, requests):
        with SessionLocal() as other:  # 8A-2B-6: stav zařízení je v okamžiku odeslání už commitnutý
            seen["before_submit"] = other.get(ESLDevice, world.device.id).display_sync_state
        return real_submit(self, context, requests)

    monkeypatch.setattr(simulator_module.SimulatorAdapter, "submit", spying_submit)

    item = _update(db, world)

    assert seen["before_submit"] == "PENDING"                       # desired se změnil
    assert item.status == JobStatus.SUCCESS and world.device.display_sync_state == "UNCONFIRMED"  # přijato, nepotvrzeno
    assert world.device.desired_price == world.device.actual_price  # rovná cena nic nepotvrzuje
    clock[0] += timedelta(seconds=10)
    assert _readback(db, world).display_sync_state == "UNCONFIRMED"  # před lhůtou: zařízení hlásí rozpracovaný obsah
    clock[0] += timedelta(seconds=25)
    assert _poll(db, world).display_sync_state == "IN_SYNC"
    assert world.device.confirmed_fingerprint == world.device.desired_fingerprint


def test_resending_identical_content_with_delay_stays_in_sync(db, world):
    """Zařízení má rozpracovaný refresh TÉHOŽ obsahu, který už zobrazuje — readback desired obsah
    potvrzuje, takže IN_SYNC je pravdivý (nic se nezměnilo, verze taky ne)."""
    _update(db, world)
    before = _snapshot(world.device)
    _sim().set_confirm_delay(world.hw, 30, connection_id=world.cid)
    assert _update(db, world).status == JobStatus.SUCCESS
    assert world.device.status == ESLStatus.UPDATING and world.device.display_sync_state == "IN_SYNC"
    assert _snapshot(world.device) == before and world.device.confirmed_fingerprint == before[0]


def test_readback_mismatch_is_drift_even_with_equal_prices(db, world):
    _update(db, world)
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    _change_content_keeping_price(db, world)

    item = _update(db, world)
    device = world.device

    assert item.status == JobStatus.SUCCESS
    assert device.display_sync_state == "DRIFT" and device.confirmed_fingerprint not in (None, device.desired_fingerprint)
    assert (device.desired_price, device.actual_price, device.sync_status) == (20.0, 20.0, SyncStatus.OUT_OF_SYNC)
    assert _readback(db, world).display_sync_state == "DRIFT"

    _sim().set_readback_mismatch(world.hw, False, connection_id=world.cid)
    _update(db, world)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.desired_version == 2  # stejný desired obsah


def test_unknown_outcome_that_applied_is_unconfirmed_then_in_sync_after_query(db, world):
    _update(db, world)
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=True, connection_id=world.cid)
    _change_content_keeping_price(db, world)

    item = _update(db, world)

    # 8A-2B-6: nejistý výsledek se OVĚŘÍ dotazem hned v témže běhu operace (VERIFY_REQUIRED -> query),
    # bez druhého odeslání. Dotaz doložil, že se obsah aplikoval -> položka SUCCESS, displej IN_SYNC.
    assert item.status == JobStatus.SUCCESS and item.attempts == 1
    assert world.device.display_sync_state == "IN_SYNC"
    assert _poll(db, world).display_sync_state == "IN_SYNC"
    assert world.device.confirmed_fingerprint == world.device.desired_fingerprint


def test_unknown_outcome_that_did_not_apply_is_unconfirmed_then_drift_after_query(db, world):
    _update(db, world)
    old = world.device.desired_fingerprint
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=False, connection_id=world.cid)
    _change_content_keeping_price(db, world)

    item = _update(db, world)

    # 8A-2B-6: ověřovací dotaz proběhne hned (před jakýmkoliv dalším odesláním) a doloží starý obsah.
    assert item.status == JobStatus.RETRYING and item.attempts == 1
    assert world.device.display_sync_state == "DRIFT"
    device = _readback(db, world)
    assert (device.display_sync_state, device.confirmed_fingerprint) == ("DRIFT", old)


def test_accepted_but_display_unchanged_is_never_in_sync(db, world):
    """PERF-3: provider přijal, displej dál ukazuje starý obsah."""
    _update(db, world)
    old = world.device.desired_fingerprint
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)
    _change_content_keeping_price(db, world)

    assert _update(db, world).status == JobStatus.SUCCESS
    assert world.device.display_sync_state == "UNCONFIRMED"          # před readbackem, který by něco doložil
    for _ in range(2):
        assert _readback(db, world).display_sync_state == "UNCONFIRMED"  # zařízení pořád hlásí rozpracovaný obsah
    assert _poll(db, world).display_sync_state == "UNCONFIRMED"      # ani celý poll (vč. automatické opravy) nic nepotvrdí
    _sim()._update(world.hw, world.cid, update_in_flight=False)      # zařízení přijatý obsah zahodilo
    device = _readback(db, world)
    assert (device.display_sync_state, device.confirmed_fingerprint) == ("DRIFT", old)
    assert device.sync_status == SyncStatus.OUT_OF_SYNC and device.desired_price == device.actual_price


def test_offline_update_fails_and_recovery_confirms(db, world):
    _update(db, world)
    confirmed = world.device.confirmed_fingerprint
    _sim().set_online(world.hw, False, connection_id=world.cid)
    world.product.base_price = Decimal("23.00")
    db.commit()

    item = _update(db, world)

    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert world.device.display_sync_state == "FAILED" and world.device.confirmed_fingerprint == confirmed
    _sim().set_online(world.hw, True, connection_id=world.cid)
    assert _update(db, world).status == JobStatus.SUCCESS
    assert world.device.display_sync_state == "IN_SYNC" and world.device.actual_price == 23.0


# ==================================================================================== POLL

def test_passive_unreachable_poll_does_not_touch_content_truth(db, world):
    _update(db, world)
    before = (world.device.confirmed_fingerprint, world.device.confirmed_at, world.device.confirmation_level,
              *_snapshot(world.device))
    _sim().set_online(world.hw, False, connection_id=world.cid)

    device = _poll(db, world)

    assert (device.status, device.sync_status) == (ESLStatus.OFFLINE, SyncStatus.UNKNOWN)  # zdraví se mění zvlášť
    assert device.display_sync_state == "IN_SYNC"
    assert (device.confirmed_fingerprint, device.confirmed_at, device.confirmation_level, *_snapshot(device)) == before
    _sim().set_online(world.hw, True, connection_id=world.cid)
    assert _poll(db, world).sync_status == SyncStatus.IN_SYNC


def test_poll_never_renders_or_changes_desired(db, world):
    _update(db, world)
    before, renders = _snapshot(world.device), db.query(ESLRender).filter(ESLRender.esl_device_id == world.device.id).count()
    audits = db.query(AuditLog).filter(AuditLog.entity_id == str(world.device.id)).count()
    for _ in range(3):
        _poll(db, world)
    assert _snapshot(world.device) == before
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == world.device.id).count() == renders
    assert db.query(AuditLog).filter(AuditLog.entity_id == str(world.device.id)).count() == audits  # žádný audit z pollu


def test_poll_applies_stale_confirmation_as_drift(db, world):
    _update(db, world)
    confirmed = world.device.confirmed_fingerprint
    set_desired_content(world.device, B, required=DISPLAY, now=datetime.now(timezone.utc))  # novější záměr
    db.commit()
    device = _readback(db, world)  # hardware dál potvrzuje starý obsah
    assert (device.display_sync_state, device.confirmed_fingerprint, device.desired_fingerprint) == ("DRIFT", confirmed, B)
    assert device.sync_status == SyncStatus.OUT_OF_SYNC


def test_equal_prices_alone_never_produce_legacy_in_sync(db, world):
    """Zařízení s rovnými cenami, ale bez shody otisků: sync_status nesmí být IN_SYNC."""
    _update(db, world)
    device = world.device
    for fingerprint in (B, None):  # jiný desired obsah / žádný desired obsah
        db.execute(text("UPDATE esl_devices SET desired_fingerprint = :f, display_sync_state = 'UNKNOWN',"
                        " desired_price = 20.0, actual_price = 20.0, sync_status = 'IN_SYNC' WHERE id = :id"),
                   {"f": fingerprint, "id": device.id})
        db.commit()
        polled = _readback(db, world)
        assert polled.desired_price == polled.actual_price == 20.0
        assert polled.display_sync_state != "IN_SYNC" and polled.sync_status != SyncStatus.IN_SYNC


def test_device_without_comparable_evidence_stays_unknown(db, tenant, store):
    """Virtuální displej, který nikdy nic nezobrazil: žádný otisk -> nic se nevymýšlí."""
    device = _business_device(db, tenant, store=store)
    poll_one_device(db, tenant.id, device.id, {})
    db.refresh(device)
    assert (device.display_sync_state, device.confirmed_fingerprint, device.confirmation_level, device.sync_status) == (
        "UNKNOWN", None, "NONE", SyncStatus.UNKNOWN)


def test_poll_adds_no_render_or_topology_query_per_device(db, tenant, store):
    """NF-22: stav displeje se počítá z řádku zařízení a snímku topologie — žádný dotaz navíc na zařízení."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("5.00"))
    devices = [_business_device(db, tenant, product=product, store=store) for _ in range(3)]
    for device in devices:
        _update(db, SimpleNamespace(tenant=tenant, device=device))
    db.rollback()
    statements: list[str] = []
    listener = lambda conn, cursor, statement, *_: statements.append(statement)  # noqa: E731
    session = SessionLocal()
    try:
        compat.prefetch_provider_connections(session, {tenant.id})
        event.listen(engine, "before_cursor_execute", listener)
        counts = []
        for device in devices:
            start = len(statements)
            poll_one_device(session, tenant.id, device.id, {})
            session.expunge_all()
            counts.append(len(statements) - start)
    finally:
        event.remove(engine, "before_cursor_execute", listener)
        session.close()
    assert len(set(counts)) == 1, counts  # konstantní počet dotazů na zařízení
    forbidden = ("esl_renders", "esl_templates", "esl_template_versions", "esl_provider_connections", "gateways", "products")
    assert not [s for s in statements if any(f"FROM {table}" in s or f"JOIN {table}" in s for table in forbidden)]


# ============================================================================ KOMPATIBILITA

@pytest.fixture()
def api_admin(db, tenant):
    return _user(db, tenant, RoleName.TENANT_ADMIN)


def test_device_api_exposes_display_state_and_keeps_legacy_fields(db, world, api_admin):
    _update(db, world)
    body = client.get(f"/api/esl/{world.device.id}", headers=_auth(api_admin)).json()
    assert {"desired_price", "actual_price", "sync_status"} <= set(body)
    assert (body["display_sync_state"], body["desired_version"], body["confirmation_level"]) == ("IN_SYNC", 1, "DISPLAY_CONFIRMED")
    assert body["desired_fingerprint"] == body["confirmed_fingerprint"] == world.device.desired_fingerprint
    assert body["desired_changed_at"] and body["confirmed_at"]
    listed = client.get("/api/esl", headers=_auth(api_admin)).json()["items"]
    assert next(d for d in listed if d["id"] == str(world.device.id))["display_sync_state"] == "IN_SYNC"
    assert "image_base64" not in str(body)  # otisk je důkaz, bajty renderu se nevydávají


def test_refresh_status_api_applies_fingerprint_evidence(db, world, api_admin):
    _update(db, world)
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    _change_content_keeping_price(db, world)
    _update(db, world)
    _sim().set_readback_mismatch(world.hw, False, connection_id=world.cid)

    drift = client.post(f"/api/esl/{world.device.id}/refresh-status", headers=_auth(api_admin))
    assert drift.status_code == 200
    assert (drift.json()["display_sync_state"], drift.json()["sync_status"]) == ("DRIFT", "OUT_OF_SYNC")
    assert drift.json()["desired_price"] == drift.json()["actual_price"]

    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason="TEST")
    process_job_item(db, job, db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one())
    ok = client.post(f"/api/esl/{world.device.id}/refresh-status", headers=_auth(api_admin)).json()
    assert (ok["display_sync_state"], ok["sync_status"], ok["confirmation_level"]) == ("IN_SYNC", "IN_SYNC", "DISPLAY_CONFIRMED")


def test_simulator_view_price_label_comes_from_render_history(db, world, api_admin):
    """Adaptér cenu nedostává; vývojářský náhled ji dohledá podle obrazu v historii renderů."""
    _update(db, world)
    stored = _sim().get_virtual_display(world.hw, connection_id=world.cid)
    assert stored["confirmed_price"] is None and stored["in_sync"] is True
    display = client.get(f"/api/esl/{world.device.id}/simulator", headers=_auth(api_admin)).json()["display"]
    assert (display["confirmed_price"], display["pending_price"], display["in_sync"]) == (20.0, None, True)


# ================================================================== SOUBĚH / VERZE POD ZÁMKEM

def test_concurrent_attempts_for_same_content_bump_version_once(db, world):
    """Dvě souběžné práce nad stejným desired obsahem se serializují řádkovým zámkem zařízení."""
    barrier, errors = threading.Barrier(2), []

    def attempt():
        session = SessionLocal()
        try:
            barrier.wait(timeout=10)
            device = session.query(ESLDevice).filter(ESLDevice.id == world.device.id).populate_existing().with_for_update().one()
            set_desired_content(device, A, required=DISPLAY, now=datetime.now(timezone.utc))
            session.commit()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            session.close()

    threads = [threading.Thread(target=attempt) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    db.refresh(world.device)
    assert not errors and (world.device.desired_fingerprint, world.device.desired_version) == (A, 1)


def test_sequential_real_updates_are_monotonic(db, world):
    versions = []
    for price in ("20.00", "20.00", "21.00", "22.00", "22.00", "20.00"):
        world.product.base_price = Decimal(price)
        db.commit()
        _update(db, world)
        versions.append(world.device.desired_version)
    assert versions == [1, 1, 2, 3, 3, 4]


# ========================================================= POŽADOVANÁ ÚROVEŇ / STROP ADAPTÉRU

class _AckOnlyAdapter(ESLAdapterV2):
    """Výrobce bez readbacku: umí nejvýš DEVICE_ACKNOWLEDGED a obsah doložit neumí."""

    def describe(self):
        return AdapterDescriptor("ack_only", "Ack only", ProviderCapabilities(
            supports_batch_submit=False, supports_async_operations=False, supports_operation_id=False,
            supports_idempotency_key=False, supports_status_query=True, supports_readback=False, supports_webhooks=False,
            supports_discovery=False, supports_health_observation=False,
            max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED,
            supported_operations=frozenset({OperationKind.DISPLAY_UPDATE}), supported_payload_formats=("PNG",),
            supported_connection_modes=("VENDOR_CLOUD",),
        ))

    def encode(self, image, model=None):
        return EncodedPayload(image.data, image.format, hashlib.sha256(image.data).hexdigest())

    def submit(self, context, requests):
        return [SubmitOutcome(r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED)
                for r in requests]

    def query(self, context, targets, *, fresh=True):
        return [QueryResult(target=t, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True, device_status="ONLINE",
                            content=ContentEvidence(checksum="f" * 64))  # wire checksum bez srovnatelného otisku
                for t in targets]


@pytest.fixture()
def ack_only():
    register_adapter("ack_only", _AckOnlyAdapter())
    yield
    v1_registry._ADAPTERS.pop("ack_only")


def _ack_world(db, tenant, store, required):
    if not db.execute(text("SELECT 1 FROM esl_templates WHERE tenant_id = :t AND role = 'BASIC'"), {"t": tenant.id}).first():
        _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    connection = ESLProviderConnection(
        tenant_id=tenant.id, name=f"ack-{uuid.uuid4().hex[:8]}", adapter_key="ack_only", connection_mode="VENDOR_CLOUD",
        admin_state="ENABLED", required_confirmation_level=required,
    )
    db.add(connection)
    db.commit()
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=f"ACK-{uuid.uuid4().hex[:8]}", adapter_type="ack_only", display_width=296,
        display_height=128, display_colors=[], store_id=store.id, status=ESLStatus.UNKNOWN,
        assigned_product_id=_product(db, tenant, base_price=Decimal("7.00")).id, provider_connection_id=connection.id,
    )
    db.add(device)
    db.commit()
    return SimpleNamespace(tenant=tenant, device=device, connection=connection)


@pytest.mark.parametrize("required, expected_state, expected_sync", [
    (None, "UNCONFIRMED", SyncStatus.UNKNOWN),                     # výchozí DISPLAY_CONFIRMED: nikdy IN_SYNC
    ("DISPLAY_CONFIRMED", "UNCONFIRMED", SyncStatus.UNKNOWN),
    ("DEVICE_ACKNOWLEDGED", "IN_SYNC", SyncStatus.IN_SYNC),       # vědomě snížený požadavek
    ("PROVIDER_ACCEPTED", "IN_SYNC", SyncStatus.IN_SYNC),
])
def test_provider_without_readback_follows_the_required_level(db, tenant, store, ack_only, required, expected_state, expected_sync):
    world = _ack_world(db, tenant, store, required)
    item = _update(db, world)
    device = world.device
    assert item.status == JobStatus.SUCCESS
    assert (device.display_sync_state, device.sync_status) == (expected_state, expected_sync)
    if expected_state == "IN_SYNC":
        # IN_SYNC je poctivě označený úrovní, na které stojí — ne DISPLAY_CONFIRMED.
        assert (device.confirmed_fingerprint, device.confirmation_level) == (device.desired_fingerprint, "DEVICE_ACKNOWLEDGED")
        assert device.actual_price == device.desired_price == 7.0
        assert find_false_in_sync(db) == []
        poll_one_device(db, tenant.id, device.id, {})  # dotaz bez srovnatelného otisku IN_SYNC nezruší
        db.refresh(device)
        assert device.display_sync_state == "IN_SYNC"
    else:
        # Vendor checksum se NIKDY nezapíše jako confirmed_fingerprint.
        assert (device.confirmed_fingerprint, device.confirmation_level, device.actual_price) == (None, "NONE", None)


def test_adapter_max_confirmation_validation(db, tenant, ack_only):
    problems = hardware_admin_service.confirmation_problems
    assert problems("simulator", None) == []  # systémový simulátor umí DISPLAY_CONFIRMED
    for level in ("PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED"):
        assert problems("simulator", level) == []
    assert problems("ack_only", "DEVICE_ACKNOWLEDGED") == [] and problems("ack_only", "PROVIDER_ACCEPTED") == []
    assert "nejvýše DEVICE_ACKNOWLEDGED" in problems("ack_only", "DISPLAY_CONFIRMED")[0]
    assert "nejvýše DEVICE_ACKNOWLEDGED" in problems("ack_only", None)[0]  # výchozí požadavek je nesplnitelný
    for bad in ("NONE", "BOGUS", ""):
        assert problems("simulator", bad)[0].startswith("Neplatná required_confirmation_level")

    connection = ESLProviderConnection(tenant_id=tenant.id, name=f"v-{uuid.uuid4().hex[:8]}", adapter_key="ack_only",
                                       connection_mode="VENDOR_CLOUD")
    assert hardware_admin_service.validate_connection(connection, tenant.id)["valid"] is False
    connection.required_confirmation_level = "DEVICE_ACKNOWLEDGED"
    assert hardware_admin_service.validate_connection(connection, tenant.id)["valid"] is True


def test_system_simulator_connection_is_valid_with_default_requirement(db, world):
    connection = db.get(ESLProviderConnection, world.cid)
    assert connection.required_confirmation_level is None
    assert hardware_admin_service.validate_connection(connection, world.tenant.id)["valid"] is True
    assert compat.required_confirmation_level_of(world.device) is DISPLAY


def test_provider_connection_api_manages_required_confirmation_level(db, tenant, api_admin, ack_only):
    headers, base = _auth(api_admin), "/api/provider-connections"
    payload = {"name": f"api-{uuid.uuid4().hex[:8]}", "adapter_key": "ack_only", "connection_mode": "VENDOR_CLOUD"}

    too_strong = client.post(base, json={**payload, "required_confirmation_level": "DISPLAY_CONFIRMED"}, headers=headers)
    assert too_strong.status_code == 422 and "nejvýše DEVICE_ACKNOWLEDGED" in too_strong.json()["detail"]
    assert client.post(base, json={**payload, "required_confirmation_level": "BOGUS"}, headers=headers).status_code == 422

    created = client.post(base, json=payload, headers=headers)
    assert created.status_code == 201
    body = created.json()
    assert (body["required_confirmation_level"], body["effective_required_confirmation_level"]) == (None, "DISPLAY_CONFIRMED")
    url = f"{base}/{body['id']}"

    # Výchozí požadavek adaptér nesplní -> validate hlásí problém a enable odmítne.
    assert client.post(f"{url}/validate", headers=headers).json()["valid"] is False
    assert client.post(f"{url}/enable", headers=headers).status_code == 422

    assert client.patch(url, json={"required_confirmation_level": "NONE"}, headers=headers).status_code == 422
    lowered = client.patch(url, json={"required_confirmation_level": "DEVICE_ACKNOWLEDGED"}, headers=headers)
    assert lowered.status_code == 200
    assert lowered.json()["effective_required_confirmation_level"] == "DEVICE_ACKNOWLEDGED"
    assert client.post(f"{url}/validate", headers=headers).json()["valid"] is True
    assert client.post(f"{url}/enable", headers=headers).status_code == 200
    # Povolená connection se nesmí stát nesplnitelnou návratem na výchozí hodnotu.
    assert client.patch(url, json={"required_confirmation_level": None}, headers=headers).status_code == 422

    audit = db.query(AuditLog).filter(AuditLog.entity_id == body["id"], AuditLog.entity_type == "ESLProviderConnection").all()
    assert any("required_confirmation_level" in (entry.details or {}).get("changed_fields", []) for entry in audit)


def test_tightening_the_requirement_demotes_weakly_confirmed_devices(db, tenant, store, api_admin, ack_only):
    world = _ack_world(db, tenant, store, "PROVIDER_ACCEPTED")
    _update(db, world)
    assert world.device.display_sync_state == "IN_SYNC"
    other = _ack_world(db, tenant, store, "PROVIDER_ACCEPTED")  # jiná connection — nesmí být dotčena
    _update(db, other)
    db.execute(text("UPDATE esl_provider_connections SET admin_state = 'DISABLED' WHERE id = :id"), {"id": world.connection.id})
    db.execute(text("UPDATE esl_devices SET confirmation_level = 'PROVIDER_ACCEPTED' WHERE id IN (:a, :b)"),
               {"a": world.device.id, "b": other.device.id})
    db.commit()

    response = client.patch(f"/api/provider-connections/{world.connection.id}",
                            json={"required_confirmation_level": "DEVICE_ACKNOWLEDGED"}, headers=_auth(api_admin))

    assert response.status_code == 200
    db.refresh(world.device)
    db.refresh(other.device)
    assert world.device.display_sync_state == "UNCONFIRMED" and other.device.display_sync_state == "IN_SYNC"
    assert (world.device.sync_status, other.device.sync_status) == (SyncStatus.OUT_OF_SYNC, SyncStatus.IN_SYNC)
    assert find_false_in_sync(db) == []


def test_false_in_sync_invariant_checks_fingerprints_and_policy(db, world):
    _update(db, world)
    assert find_false_in_sync(db) == [] and display_state_report(db)["false_in_sync"] == 0
    # IN_SYNC na slabším důkazu, než connection vyžaduje (DB CHECK politiku jiné tabulky vyjádřit neumí).
    db.execute(text("UPDATE esl_devices SET confirmation_level = 'DEVICE_ACKNOWLEDGED' WHERE id = :id"), {"id": world.device.id})
    db.commit()
    violations = find_false_in_sync(db)
    assert [(v["id"], v["confirmation_level"], v["required_level"]) for v in violations] == [
        (world.device.id, "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED")]
    db.execute(text("UPDATE esl_devices SET confirmation_level = 'DISPLAY_CONFIRMED' WHERE id = :id"), {"id": world.device.id})
    db.commit()


# =============================================================================== BOOTSTRAP

def _as_after_migration(db, device) -> None:
    db.execute(text(
        "UPDATE esl_devices SET desired_fingerprint = NULL, desired_version = 0, desired_changed_at = NULL,"
        " confirmed_fingerprint = NULL, confirmed_at = NULL, confirmation_level = 'NONE', display_sync_state = 'UNKNOWN'"
        " WHERE id = :id"), {"id": device.id})
    db.commit()
    db.refresh(device)


def _counts(db, device) -> tuple:
    return (db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).count(),
            db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).count())


def test_bootstrap_sets_desired_without_sending_anything(db, world):
    _update(db, world)
    displayed = world.device.desired_fingerprint
    _as_after_migration(db, world.device)
    before = _counts(db, world.device)
    stored = _sim().get_virtual_display(world.hw, connection_id=world.cid)

    assert _poll(db, world).display_sync_state == "UNKNOWN"  # readback zapíše jen potvrzený otisk
    assert world.device.confirmed_fingerprint == displayed and world.device.sync_status == SyncStatus.UNKNOWN

    dry = bootstrap_display_state(db, tenant_id=world.tenant.id)
    db.refresh(world.device)
    assert (dry["mode"], dry["candidates"], dry["in_sync"]) == ("dry-run", 1, 1) and world.device.desired_fingerprint is None

    applied = bootstrap_display_state(db, apply=True, tenant_id=world.tenant.id)
    db.refresh(world.device)
    assert (applied["candidates"], applied["desired_set"], applied["in_sync"]) == (1, 1, 1)
    assert (world.device.desired_fingerprint, world.device.desired_version, world.device.display_sync_state) == (displayed, 1, "IN_SYNC")
    # Nic se neposlalo, nevyrenderovalo do DB ani nezařadilo.
    assert _counts(db, world.device) == before
    after = _sim().get_virtual_display(world.hw, connection_id=world.cid)
    assert {k: v for k, v in after.items() if k != "last_seen"} == {k: v for k, v in stored.items() if k != "last_seen"}

    again = bootstrap_display_state(db, apply=True, tenant_id=world.tenant.id)  # idempotentní
    assert (again["candidates"], again["desired_set"]) == (0, 0)
    assert _update(db, world).status == JobStatus.SUCCESS and world.device.desired_version == 1  # stejný obsah jako bootstrap


def test_bootstrap_without_confirmed_evidence_is_pending_and_drift_is_left_to_readback(db, world):
    _update(db, world)
    _as_after_migration(db, world.device)
    report = bootstrap_display_state(db, apply=True, tenant_id=world.tenant.id)
    db.refresh(world.device)
    assert report["pending_no_confirmed_evidence"] == 1 and world.device.display_sync_state == "PENDING"
    assert world.device.confirmed_fingerprint is None  # potvrzení si bootstrap nevymýšlí
    assert _poll(db, world).display_sync_state == "IN_SYNC"

    _as_after_migration(db, world.device)
    _poll(db, world)
    _change_content_keeping_price(db, world)  # desired obsah se mezitím změnil, displej ukazuje starý
    report = bootstrap_display_state(db, apply=True, tenant_id=world.tenant.id)
    db.refresh(world.device)
    assert report["pending_confirmed_differs"] == 1 and world.device.display_sync_state == "PENDING"


def test_bootstrap_leaves_unresolvable_devices_unknown(db, tenant, store):
    no_product = _business_device(db, tenant, store=store)
    no_template = _business_device(db, tenant, product=_product(db, tenant), store=store)  # tenant nemá šablonu
    report = bootstrap_display_state(db, apply=True, tenant_id=tenant.id)
    assert report["left_unknown"] == {"no_product": 1, "pending_update_job": 0, "render_unresolvable": 1}
    for device in (no_product, no_template):
        db.refresh(device)
        assert (device.display_sync_state, device.desired_fingerprint, device.desired_version) == ("UNKNOWN", None, 0)


def test_bootstrap_resets_stale_price_based_legacy_in_sync(db, tenant, store):
    """Stav po migraci: sync_status = IN_SYNC ze shody cen, stav displeje UNKNOWN (i u zařízení, která poll nenavštíví)."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    no_product = _business_device(db, tenant, store=store)
    resolvable = _business_device(db, tenant, product=_product(db, tenant), store=store)
    db.execute(text("UPDATE esl_devices SET sync_status = 'IN_SYNC', desired_price = 10, actual_price = 10 WHERE id IN (:a, :b)"),
               {"a": no_product.id, "b": resolvable.id})
    db.commit()

    dry = bootstrap_display_state(db, tenant_id=tenant.id)
    assert dry["legacy_in_sync_reset"] == 2
    db.refresh(no_product)
    assert no_product.sync_status == SyncStatus.IN_SYNC  # dry-run nic nezapisuje

    applied = bootstrap_display_state(db, apply=True, tenant_id=tenant.id)
    for device in (no_product, resolvable):
        db.refresh(device)
    assert (no_product.display_sync_state, no_product.sync_status) == ("UNKNOWN", SyncStatus.UNKNOWN)
    assert (resolvable.display_sync_state, resolvable.sync_status) == ("PENDING", SyncStatus.OUT_OF_SYNC)
    assert applied["legacy_in_sync_reset"] == 1  # druhé zařízení dorovnal už zápis desired obsahu
    assert bootstrap_display_state(db, apply=True, tenant_id=tenant.id)["legacy_in_sync_reset"] == 0
    stale = db.execute(text("SELECT count(*) FROM esl_devices WHERE tenant_id = :t AND sync_status = 'IN_SYNC'"
                            " AND display_sync_state <> 'IN_SYNC'"), {"t": tenant.id}).scalar()
    assert stale == 0 and "legacy_in_sync_without_display_in_sync" in display_state_report(db)


def test_bootstrap_is_bounded(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    for _ in range(5):
        _business_device(db, tenant, product=product, store=store)
    first = bootstrap_display_state(db, apply=True, tenant_id=tenant.id, batch_size=2, limit=3)
    assert (first["candidates"], first["desired_set"]) == (3, 3)
    rest = bootstrap_display_state(db, apply=True, tenant_id=tenant.id, batch_size=2)
    assert (rest["candidates"], rest["desired_set"]) == (2, 2)


# ======================================================================= STATICKÁ POJISTKA

_SYNC_MODULES = (
    "services/esl_update_service.py", "services/display_state_service.py", "worker.py", "hardware/compat.py",
    "hardware/display_state.py", "hardware/content_fingerprint.py", "hardware/contracts.py",
    "adapters/esl/simulator.py", "api/routes/esl.py",
)
_PRICE_READBACK_NAMES = {"actual_price", "confirmed_price", "pending_price"}


def _names(node: ast.AST) -> set[str]:
    return ({n.attr for n in ast.walk(node) if isinstance(n, ast.Attribute)}
            | {n.id for n in ast.walk(node) if isinstance(n, ast.Name)}
            | {n.value for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str)})


def test_no_synchronization_decision_compares_prices():
    """
    Cílená AST pojistka nad kódem synchronizace displeje: žádné POROVNÁNÍ nesmí sahat na cenu z readbacku
    (actual_price / confirmed_price / pending_price). Cenová logika jinde (pricing, reporty) se nehlídá;
    porovnání desired_price s CÍLOVOU cenou (potřeba nového jobu) cenu z readbacku nepoužívá.
    """
    offenders = []
    for relative in _SYNC_MODULES:
        tree = ast.parse((_APP / relative).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Compare) or all(isinstance(op, (ast.Is, ast.IsNot)) for op in node.ops):
                continue  # `x is None` není porovnání hodnot
            if _names(node) & _PRICE_READBACK_NAMES:
                offenders.append(f"{relative}:{node.lineno}")
    assert offenders == []


def test_price_side_channel_is_gone_from_hardware_synchronization():
    for relative in _SYNC_MODULES:
        source = (_APP / relative).read_text(encoding="utf-8")
        assert "legacy_confirmed_price" not in source and "LEGACY_PRICE_ATTRIBUTE" not in source, relative
    assert not hasattr(compat, "legacy_confirmed_price") and not hasattr(compat, "LEGACY_PRICE_ATTRIBUTE")
    # Update tok ani compat vrstva adaptéru žádné popisky obsahu (a tedy ani cenu) nepředávají.
    for relative in ("services/esl_update_service.py", "hardware/compat.py"):
        tree = ast.parse((_APP / relative).read_text(encoding="utf-8"))
        assert not [n for n in ast.walk(tree) if isinstance(n, ast.keyword) and n.arg == "content_attributes"], relative


def test_legacy_in_sync_is_written_only_as_a_projection_of_display_state():
    """sync_status = IN_SYNC nesmí nikdo přiřadit přímo — jen projekce legacy_sync_status(display_sync_state)."""
    offenders = []
    for path in _APP.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Assign):
                continue
            targets = [t for t in node.targets if isinstance(t, ast.Attribute) and t.attr == "sync_status"]
            if targets and "IN_SYNC" in _names(node.value):
                offenders.append(f"{path.relative_to(_APP)}:{node.lineno}")
    assert offenders == []


def test_display_state_strings_are_written_only_by_the_central_model():
    offenders = []
    for path in _APP.rglob("*.py"):
        if path.name == "display_state.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            # 8A-2B-6: `operation.*` / `attempt.*` jsou sloupce hardware operace a jejího pokusu (cíl a
            # důkaz), ne stav displeje zařízení — ten dál zapisuje jen display_state.py.
            if isinstance(node, ast.Assign) and any(
                    isinstance(t, ast.Attribute) and t.attr in ("display_sync_state", "confirmed_fingerprint",
                                                                "desired_fingerprint", "desired_version", "confirmation_level")
                    and not (isinstance(t.value, ast.Name) and t.value.id in ("operation", "attempt", "query_attempt"))
                    for t in node.targets):
                offenders.append(f"{path.relative_to(_APP)}:{node.lineno}")
    assert offenders == []


def test_content_test_helper_distinguishes_content():
    assert fingerprint_of(1.0) == content_fingerprint(content_image(1.0)) != fingerprint_of(2.0)
