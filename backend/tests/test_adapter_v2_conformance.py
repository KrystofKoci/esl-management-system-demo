"""
8A-2B-2 — conformance běhy + testy samotného kontraktu.

- `TestSimulatorConformance`: simulátor je PRVNÍ adaptér, který projde obecný kit.
- `TestFakeAdapterConformance`: stejný kit nad testovacím fake adaptérem s úplně jinou deklarací
  (async, ID operací, bez readbacku, jiný wire formát) — důkaz, že kit není šitý na simulátor.
- zbytek: výsledky, které simulátor přirozeně nevyrobí (UNKNOWN_OUTCOME, RATE_LIMITED, AUTH_FAILED,
  CONFIRMED, provider_operation_id), a validace typů kontraktu.

`FakeAdapter` žije JEN v testech — do registry aplikace se žádné atrapy výrobců nepřidávají.
"""
import dataclasses
import hashlib
import uuid

import pytest

from adapter_conformance import AdapterConformance
from app.hardware.contracts import (
    AdapterContext, AdapterDescriptor, CanonicalImage, ConfirmationLevel, ContentEvidence, DeviceTarget, EncodedPayload,
    ESLAdapterV2, HealthObservation, OperationKind, OutcomeClass, ProviderCapabilities, QueryResult,
    RateLimitDeclaration, SubmitOutcome, SubmitRequest,
)
from app.hardware.registry import get_adapter_v2


class FakeAdapter(ESLAdapterV2):
    """
    Skriptovaný async provider. Výsledek určuje prefix `hardware_id`:
    RL- rate limit · AUTH- neplatné credentials · UNK- nejistý výsledek · DONE- potvrzeno · jinak přijato.
    `_known`/`_operations` zastupují stav NA STRANĚ PROVIDERA (jako Redis u simulátoru), ne stav volání.
    """

    DESCRIPTOR = AdapterDescriptor(
        adapter_key="fake",
        display_name="Conformance fake",
        capabilities=ProviderCapabilities(
            supports_batch_submit=True, max_batch_size=2, supports_async_operations=True, supports_operation_id=True,
            supports_idempotency_key=True, supports_status_query=True, supports_readback=False, supports_webhooks=True,
            supports_discovery=False, supports_health_observation=True,
            max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED,
            supported_operations=frozenset({OperationKind.PROVISION, OperationKind.DISPLAY_UPDATE}),
            supported_payload_formats=("RAW1",),
            rate_limit=RateLimitDeclaration(max_requests_per_minute=600, max_concurrent_requests=4),
            extensions={"x.fake.region": "test"},
        ),
    )

    def __init__(self):
        self._known: set[str] = set()
        self._operations: dict[str, str] = {}

    def describe(self):
        return self.DESCRIPTOR

    def encode(self, image, model=None):
        data = b"RAW1" + image.data
        return EncodedPayload(data=data, format="RAW1", checksum=hashlib.sha256(data).hexdigest())

    def submit(self, context, requests):
        return [self._one(request) for request in requests]

    def _one(self, request: SubmitRequest) -> SubmitOutcome:
        hardware_id, rid = request.target.hardware_id, request.request_id
        if not self.DESCRIPTOR.capabilities.supports(request.kind):
            return SubmitOutcome(rid, OutcomeClass.REJECTED_PERMANENT, error_code="NOT_SUPPORTED", message="unsupported")
        if hardware_id.startswith("RL-"):
            return SubmitOutcome(rid, OutcomeClass.RATE_LIMITED, error_code="RATE_LIMITED", message="slow down", retry_after=30.0)
        if hardware_id.startswith("AUTH-"):
            return SubmitOutcome(rid, OutcomeClass.AUTH_FAILED, error_code="INVALID_CREDENTIALS", message="credentials rejected")
        if hardware_id.startswith("UNK-"):
            return SubmitOutcome(rid, OutcomeClass.UNKNOWN_OUTCOME, error_code="TIMEOUT", message="no response before deadline")
        self._known.add(hardware_id)
        if hardware_id.startswith("DONE-"):
            return SubmitOutcome(rid, OutcomeClass.CONFIRMED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED)
        key = request.idempotency_key or rid
        operation_id = self._operations.setdefault(key, f"op-{uuid.uuid4().hex[:12]}")
        return SubmitOutcome(
            rid, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.PROVIDER_ACCEPTED,
            provider_operation_id=operation_id,
        )

    def query(self, context, targets, *, fresh=True):
        return [
            QueryResult(target=t, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True, device_status="ONLINE")
            if t.hardware_id in self._known else
            QueryResult(target=t, outcome_class=OutcomeClass.REJECTED_PERMANENT, known=False, error_code="DEVICE_NOT_FOUND")
            for t in targets
        ]

    def observe_health(self, context, gateway_ids=()):
        return [HealthObservation(reachable=True, status="ONLINE")]

    def parse_callback(self, context, headers, body):
        request_id, operation_id = body.decode().split(":")
        return [SubmitOutcome(request_id, OutcomeClass.CONFIRMED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED,
                              provider_operation_id=operation_id)]


class TestSimulatorConformance(AdapterConformance):
    expected_adapter_key = "simulator"

    @pytest.fixture()
    def adapter(self):
        return get_adapter_v2("simulator")  # sdílený singleton z registry — přesně to, co běží v aplikaci


class TestFakeAdapterConformance(AdapterConformance):
    expected_adapter_key = "fake"
    connection_mode = "VENDOR_CLOUD"

    @pytest.fixture()
    def adapter(self):
        return FakeAdapter()


# --- výsledky, které simulátor nevyrobí ---------------------------------------------------------

def _context(**overrides):
    values = dict(tenant_id=uuid.uuid4(), adapter_key="fake", provider_connection_id=uuid.uuid4(), connection_mode="VENDOR_CLOUD")
    values.update(overrides)
    return AdapterContext(**values)


def _display(hardware_id: str, **overrides) -> SubmitRequest:
    values = dict(request_id=uuid.uuid4().hex, kind=OperationKind.DISPLAY_UPDATE, target=DeviceTarget(hardware_id=hardware_id),
                  payload=EncodedPayload(b"RAW1x", "RAW1", "0" * 64))
    values.update(overrides)
    return SubmitRequest(**values)


def test_taxonomy_contains_exactly_the_approved_outcome_classes():
    assert {c.value for c in OutcomeClass} == {
        "ACCEPTED", "CONFIRMED", "REJECTED_PERMANENT", "REJECTED_TRANSIENT", "UNREACHABLE", "RATE_LIMITED",
        "AUTH_FAILED", "UNKNOWN_OUTCOME",
    }


def test_confirmation_levels_are_ordered():
    assert [level.value for level in sorted(ConfirmationLevel, key=lambda l: l.rank)] == [
        "NONE", "PROVIDER_ACCEPTED", "GATEWAY_ACCEPTED", "DEVICE_ACKNOWLEDGED", "DISPLAY_CONFIRMED",
    ]


def test_unknown_outcome_is_representable_and_not_a_success():
    """Požadavek mohl k providerovi dorazit, výsledek je nejistý — není to úspěch ani jasné odmítnutí."""
    outcome = FakeAdapter().submit(_context(), [_display("UNK-1")])[0]
    assert outcome.outcome_class is OutcomeClass.UNKNOWN_OUTCOME
    assert outcome.accepted is False
    assert outcome.confirmation_level is ConfirmationLevel.NONE
    assert outcome.error_code == "TIMEOUT" and outcome.provider_operation_id is None


def test_rate_limited_carries_retry_after():
    outcome = FakeAdapter().submit(_context(), [_display("RL-1")])[0]
    assert (outcome.outcome_class, outcome.retry_after, outcome.accepted) == (OutcomeClass.RATE_LIMITED, 30.0, False)


def test_auth_failed_is_representable():
    outcome = FakeAdapter().submit(_context(), [_display("AUTH-1")])[0]
    assert (outcome.outcome_class, outcome.error_code, outcome.accepted) == (OutcomeClass.AUTH_FAILED, "INVALID_CREDENTIALS", False)


def test_accepted_is_not_confirmed_and_carries_provider_operation_id():
    adapter = FakeAdapter()
    accepted, confirmed = adapter.submit(_context(), [_display("DEV-1"), _display("DONE-1")])
    assert accepted.outcome_class is OutcomeClass.ACCEPTED
    assert accepted.confirmation_level is ConfirmationLevel.PROVIDER_ACCEPTED
    assert accepted.provider_operation_id.startswith("op-")
    assert confirmed.outcome_class is OutcomeClass.CONFIRMED
    assert confirmed.confirmation_level is ConfirmationLevel.DEVICE_ACKNOWLEDGED
    assert confirmed.provider_operation_id is None  # ID operace je volitelné i u async-capable adaptéru


def test_idempotency_key_maps_repeated_submit_to_same_provider_operation():
    adapter = FakeAdapter()
    first = adapter.submit(_context(), [_display("DEV-2", idempotency_key="idem-1")])[0]
    second = adapter.submit(_context(), [_display("DEV-2", idempotency_key="idem-1")])[0]
    assert first.provider_operation_id == second.provider_operation_id


def test_async_completion_can_arrive_through_callback():
    adapter = FakeAdapter()
    accepted = adapter.submit(_context(), [_display("DEV-3")])[0]
    completed = adapter.parse_callback(_context(), {}, f"{accepted.request_id}:{accepted.provider_operation_id}".encode())[0]
    assert completed.outcome_class is OutcomeClass.CONFIRMED
    assert completed.provider_operation_id == accepted.provider_operation_id


def test_batch_larger_than_native_limit_still_returns_every_outcome():
    requests = [_display(f"DEV-B{i}") for i in range(5)]  # deklarovaný max_batch_size je 2
    outcomes = FakeAdapter().submit(_context(), requests)
    assert [o.request_id for o in outcomes] == [r.request_id for r in requests]


def test_mixed_batch_keeps_per_request_outcomes():
    requests = [_display("DEV-M"), _display("RL-M"), _display("UNK-M"), _display("AUTH-M")]
    classes = [o.outcome_class for o in FakeAdapter().submit(_context(), requests)]
    assert classes == [OutcomeClass.ACCEPTED, OutcomeClass.RATE_LIMITED, OutcomeClass.UNKNOWN_OUTCOME, OutcomeClass.AUTH_FAILED]


# --- validace typů kontraktu --------------------------------------------------------------------

@pytest.mark.parametrize("kwargs", [
    dict(outcome_class=OutcomeClass.ACCEPTED, error_code="X"),                                      # úspěch s chybou
    dict(outcome_class=OutcomeClass.CONFIRMED),                                                     # potvrzeno bez důkazu
    dict(outcome_class=OutcomeClass.UNREACHABLE, confirmation_level=ConfirmationLevel.DISPLAY_CONFIRMED),
    dict(outcome_class=OutcomeClass.RATE_LIMITED, retry_after=-1),
    dict(outcome_class="ACCEPTED"),                                                                 # netypovaná třída
    dict(outcome_class=OutcomeClass.ACCEPTED, evidence={"raw": object()}),                          # neskalární důkaz
])
def test_invalid_outcomes_are_rejected(kwargs):
    with pytest.raises(ValueError):
        SubmitOutcome(request_id="r", **kwargs)


def _capabilities(**overrides) -> ProviderCapabilities:
    declared = FakeAdapter.DESCRIPTOR.capabilities
    values = {f.name: getattr(declared, f.name) for f in dataclasses.fields(declared)}
    values.update(rate_limit=None, extensions={}, supported_operations=frozenset({OperationKind.DISPLAY_UPDATE}),
                  max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED)
    values.update(overrides)
    return ProviderCapabilities(**values)


@pytest.mark.parametrize("overrides", [
    dict(supports_batch_submit="yes"),
    dict(max_batch_size=0),
    dict(max_confirmation_level="DISPLAY_CONFIRMED"),
    dict(supported_operations=frozenset({"DISPLAY_UPDATE"})),
    dict(supports_readback=True, supports_status_query=False),
    dict(schema_version=99),
    dict(extensions={"region": "eu"}),                 # mimo jmenný prostor x.<adapter>.<název>
    dict(extensions={"x.fake.blob": {"nested": 1}}),   # libovolné slovníky se nepřijímají
])
def test_invalid_capability_declarations_are_rejected(overrides):
    with pytest.raises(ValueError):
        _capabilities(**overrides)


def test_capability_extensions_are_namespaced_and_read_only():
    capabilities = _capabilities(extensions={"x.fake.max_pages": 3})
    assert capabilities.extensions["x.fake.max_pages"] == 3
    with pytest.raises(TypeError):
        capabilities.extensions["x.fake.other"] = 1


def test_context_requires_connection_unless_explicitly_legacy():
    tenant_id = uuid.uuid4()
    with pytest.raises(ValueError):
        AdapterContext(tenant_id=tenant_id, adapter_key="fake")
    legacy = AdapterContext(tenant_id=tenant_id, adapter_key="fake", legacy=True)
    assert legacy.provider_connection_id is None and legacy.connection_mode is None and legacy.credentials is None


@pytest.mark.parametrize("kwargs", [
    dict(tenant_id="not-a-uuid", adapter_key="fake", legacy=True),
    dict(tenant_id=uuid.uuid4(), adapter_key="No Such Adapter", legacy=True),
    dict(tenant_id=uuid.uuid4(), adapter_key="fake", legacy=True, credentials="plaintext"),
])
def test_invalid_context_is_rejected(kwargs):
    with pytest.raises(ValueError):
        AdapterContext(**kwargs)


def test_context_is_immutable():
    context = _context(connection_config={"region": "eu"})
    with pytest.raises(dataclasses.FrozenInstanceError):
        context.tenant_id = uuid.uuid4()
    with pytest.raises(TypeError):
        context.connection_config["region"] = "us"


def test_request_rejects_business_objects_and_missing_payload():
    target = DeviceTarget(hardware_id="DEV-V")
    with pytest.raises(ValueError):
        SubmitRequest("r", OperationKind.DISPLAY_UPDATE, target)  # obsah je povinný
    with pytest.raises(ValueError):
        _display("DEV-V", content_attributes={"product": object()})  # jen skaláry, žádné ORM/pricing objekty
    with pytest.raises(ValueError):
        ContentEvidence(attributes={"campaign": ["a"]})


def test_contract_has_no_price_field():
    """Cena není součást obecného kontraktu — smí cestovat jen jako neprůhledný atribut obsahu."""
    for contract_type in (SubmitRequest, SubmitOutcome, QueryResult, ContentEvidence, AdapterContext, DeviceTarget,
                          CanonicalImage, EncodedPayload):
        assert not [f.name for f in dataclasses.fields(contract_type) if "price" in f.name]
