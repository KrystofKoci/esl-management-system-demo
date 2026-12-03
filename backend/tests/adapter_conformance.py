"""
8A-2B-2 — Adapter Contract v2 CONFORMANCE KIT.

Obecná sada testů, kterou musí projít KAŽDÝ adaptér (simulátor dnes, fyzické adaptéry v 2B-14).
Nic tu není specifické pro simulátor: testy pracují jen s kontraktem z app/hardware/contracts.py.

Použití — jedna třída na adaptér, žádné kopírování testů:

    class TestMyVendorConformance(AdapterConformance):
        expected_adapter_key = "myvendor"

        @pytest.fixture()
        def adapter(self):
            return MyVendorAdapter(...)   # proti sandboxu / fake transportu, nikdy proti produkci

Háčky k přepsání, pokud výchozí chování adaptéru nesedí: `connection_mode`, `canonical_image()`,
`new_target()`, `provision()`.
"""
import hashlib
import io
import pickle
import socket
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from PIL import Image

from app.hardware.contracts import (
    CONTRACT_VERSION, AdapterContext, AdapterDescriptor, CanonicalImage, ConfirmationLevel, DeviceModelInfo,
    DeviceTarget, EncodedPayload, ESLAdapterV2, OperationKind, OperationNotSupported, OutcomeClass,
    ProviderCapabilities, QueryResult, SecretHandle, SubmitOutcome, SubmitRequest,
)

SECRET = "conformance-secret-value-do-not-leak"


def _png(width: int = 296, height: int = 128) -> bytes:
    buffer = io.BytesIO()
    Image.new("1", (width, height), 1).save(buffer, format="PNG")
    return buffer.getvalue()


def content_image(value: float, width: int = 296, height: int = 128) -> bytes:
    """Rozlišitelný kanonický obraz pro testy: stejná hodnota = stejný obsah, jiná hodnota = jiný obsah."""
    code = int(round(float(value) * 100))
    buffer = io.BytesIO()
    Image.new("RGB", (width, height), (code % 256, (code // 256) % 256, (code // 65536) % 256)).save(buffer, format="PNG")
    return buffer.getvalue()


def fingerprint_of(value: float) -> str:
    from app.hardware.content_fingerprint import content_fingerprint

    return content_fingerprint(content_image(value))


def confirmed_content(result) -> str | None:
    """Normalizovaný otisk potvrzeného obsahu z QueryResult (None = nic srovnatelného)."""
    return result.content.content_fingerprint if result.content is not None else None


class AdapterConformance:
    expected_adapter_key: str
    connection_mode = "SIMULATED"

    # --- háčky ---------------------------------------------------------------------------------

    @pytest.fixture()
    def adapter(self) -> ESLAdapterV2:
        raise NotImplementedError("Podtřída musí dodat fixture `adapter`")

    def canonical_image(self) -> CanonicalImage:
        return CanonicalImage(data=_png(), format="PNG", width=296, height=128)

    def new_target(self, *, store_id: uuid.UUID | None = None) -> DeviceTarget:
        return DeviceTarget(
            hardware_id=f"CONF-{uuid.uuid4().hex[:12]}", device_id=uuid.uuid4(), store_id=store_id or uuid.uuid4(),
            model=DeviceModelInfo(display_width=296, display_height=128, color_palette=("black", "white")),
        )

    def provision(self, adapter: ESLAdapterV2, context: AdapterContext, target: DeviceTarget) -> None:
        if adapter.describe().capabilities.supports(OperationKind.PROVISION):
            outcome = adapter.submit(context, [SubmitRequest(uuid.uuid4().hex, OperationKind.PROVISION, target)])[0]
            assert outcome.accepted, outcome

    # --- pomocné -------------------------------------------------------------------------------

    def make_context(self, *, tenant_id=None, correlation_id=None, credentials=None) -> AdapterContext:
        return AdapterContext(
            tenant_id=tenant_id or uuid.uuid4(), adapter_key=self.expected_adapter_key,
            provider_connection_id=uuid.uuid4(), connection_mode=self.connection_mode,
            correlation_id=correlation_id, credentials=credentials,
        )

    def display_request(self, adapter: ESLAdapterV2, target: DeviceTarget, request_id: str | None = None) -> SubmitRequest:
        return SubmitRequest(
            request_id=request_id or uuid.uuid4().hex, kind=OperationKind.DISPLAY_UPDATE, target=target,
            payload=adapter.encode(self.canonical_image(), target.model), content_fingerprint="f" * 64,
        )

    def _assert_normalized(self, adapter: ESLAdapterV2, outcome: SubmitOutcome) -> None:
        capabilities = adapter.describe().capabilities
        assert isinstance(outcome, SubmitOutcome)
        assert isinstance(outcome.outcome_class, OutcomeClass)
        assert isinstance(outcome.confirmation_level, ConfirmationLevel)
        assert outcome.confirmation_level.rank <= capabilities.max_confirmation_level.rank
        assert isinstance(outcome.message, str)
        assert outcome.provider_operation_id is None or isinstance(outcome.provider_operation_id, str)
        if not capabilities.supports_operation_id:
            assert outcome.provider_operation_id is None
        if not outcome.accepted:
            assert outcome.error_code, "neúspěšný výsledek musí nést strojový error_code"

    # --- DESCRIBE / CAPABILITIES ---------------------------------------------------------------

    def test_adapter_implements_contract_v2(self, adapter):
        assert isinstance(adapter, ESLAdapterV2)

    def test_describe_is_valid_and_stable(self, adapter):
        descriptor = adapter.describe()
        assert isinstance(descriptor, AdapterDescriptor)
        assert descriptor.contract_version == CONTRACT_VERSION
        assert descriptor.adapter_key == self.expected_adapter_key
        assert descriptor.display_name
        assert adapter.describe() == descriptor  # deterministické, bez závislosti na volání

    def test_capability_declaration_is_typed(self, adapter):
        capabilities = adapter.describe().capabilities
        assert isinstance(capabilities, ProviderCapabilities)
        assert capabilities.supported_operations, "adaptér musí podporovat aspoň jednu operaci"
        assert capabilities.supported_payload_formats
        if capabilities.supports_readback:
            assert capabilities.max_confirmation_level is not ConfirmationLevel.NONE
        with pytest.raises(Exception):  # deklarace je neměnná
            capabilities.supports_batch_submit = not capabilities.supports_batch_submit

    # TODO(8A-2B-14): doplnit do kitu kontrolu normalizovaných kódů nedosažitelnosti. Adaptér musí u UNREACHABLE /
    # REJECTED_TRANSIENT vracet kód ze slovníku operations.CONNECTIVITY_ERROR_SCOPES (DEVICE_OFFLINE,
    # GATEWAY_UNREACHABLE, STORE_UNREACHABLE, PROVIDER_UNAVAILABLE, TRANSPORT_ERROR, ...). Neznámý kód se dnes
    # zařadí jako DEVICE_UNRESPONSIVE a NIKDY neotevře circuit — výpadek gateway reálného vendora by tak zůstal
    # skrytý za retry jednotlivých zařízení (nález z review 8A-2B-7P, v 2B-8 záměrně neřešeno).
    def test_undeclared_optional_operations_are_explicit(self, adapter):
        capabilities, context = adapter.describe().capabilities, self.make_context()
        if not capabilities.supports_health_observation:
            with pytest.raises(OperationNotSupported):
                adapter.observe_health(context)
        if not capabilities.supports_discovery:
            with pytest.raises(OperationNotSupported):
                adapter.discover(context)
        if not capabilities.supports_webhooks:
            with pytest.raises(OperationNotSupported):
                adapter.parse_callback(context, {}, b"")

    def test_unsupported_operation_kind_is_rejected_explicitly(self, adapter):
        unsupported = [kind for kind in OperationKind if not adapter.describe().capabilities.supports(kind)]
        if not unsupported:
            pytest.skip("adaptér deklaruje všechny operace")
        requests = [SubmitRequest(uuid.uuid4().hex, kind, self.new_target(), payload=EncodedPayload(b"x", "X", "0" * 64))
                    for kind in unsupported]
        for request, outcome in zip(requests, adapter.submit(self.make_context(), requests), strict=True):
            assert outcome.request_id == request.request_id
            assert outcome.outcome_class is OutcomeClass.REJECTED_PERMANENT
            assert outcome.error_code == "NOT_SUPPORTED"

    # --- ENCODE --------------------------------------------------------------------------------

    def test_encode_is_deterministic_and_does_not_mutate_input(self, adapter):
        image, model = self.canonical_image(), self.new_target().model
        original = bytes(image.data)
        first, second = adapter.encode(image, model), adapter.encode(image, model)
        assert first == second
        assert image.data == original

    def test_encode_output_matches_declaration(self, adapter):
        payload = adapter.encode(self.canonical_image(), self.new_target().model)
        assert isinstance(payload, EncodedPayload)
        assert payload.format in adapter.describe().capabilities.supported_payload_formats
        assert payload.checksum == hashlib.sha256(payload.data).hexdigest()

    def test_encode_has_no_external_side_effects(self, adapter, monkeypatch):
        """Žádná síť (tedy ani DB/Redis) — jakýkoliv pokus o spojení nebo odeslání test shodí."""
        def forbidden(*args, **kwargs):
            raise AssertionError("encode() se pokusil o síťové I/O")

        for name in ("connect", "connect_ex", "send", "sendall"):
            monkeypatch.setattr(socket.socket, name, forbidden)
        monkeypatch.setattr(socket, "create_connection", forbidden)
        assert adapter.encode(self.canonical_image(), self.new_target().model).data

    # --- SUBMIT --------------------------------------------------------------------------------

    def test_submit_returns_one_outcome_per_request_in_order(self, adapter):
        context = self.make_context()
        targets = [self.new_target() for _ in range(3)]
        for target in targets:
            self.provision(adapter, context, target)
        requests = [self.display_request(adapter, target) for target in targets]

        outcomes = adapter.submit(context, requests)

        assert [o.request_id for o in outcomes] == [r.request_id for r in requests]
        for outcome in outcomes:
            self._assert_normalized(adapter, outcome)
            assert outcome.accepted, outcome

    def test_submit_accepts_empty_batch(self, adapter):
        assert adapter.submit(self.make_context(), []) == []

    def test_submit_does_not_require_business_objects(self, adapter):
        """Požadavek složený jen z technických typů kontraktu stačí — žádné ORM/pricing objekty."""
        context, target = self.make_context(), self.new_target()
        self.provision(adapter, context, target)
        outcome = adapter.submit(context, [self.display_request(adapter, target)])[0]
        self._assert_normalized(adapter, outcome)

    # --- QUERY ---------------------------------------------------------------------------------

    def test_query_returns_one_result_per_target_in_order(self, adapter):
        if not adapter.describe().capabilities.supports_status_query:
            pytest.skip("adaptér nedeklaruje status query")
        context = self.make_context()
        targets = [self.new_target() for _ in range(3)]
        for target in targets:
            self.provision(adapter, context, target)

        results = adapter.query(context, targets, fresh=True)

        assert [r.target for r in results] == targets
        for result in results:
            assert isinstance(result, QueryResult)
            assert isinstance(result.outcome_class, OutcomeClass)
            assert result.known is True
            assert result.confirmation_level.rank <= adapter.describe().capabilities.max_confirmation_level.rank

    def test_query_unknown_device_is_explicit(self, adapter):
        if not adapter.describe().capabilities.supports_status_query:
            pytest.skip("adaptér nedeklaruje status query")
        result = adapter.query(self.make_context(), [self.new_target()], fresh=True)[0]
        assert result.known is False
        assert result.outcome_class not in (OutcomeClass.ACCEPTED, OutcomeClass.CONFIRMED)
        assert result.content is None

    def test_content_evidence_only_with_declared_readback(self, adapter):
        capabilities = adapter.describe().capabilities
        if not capabilities.supports_status_query:
            pytest.skip("adaptér nedeklaruje status query")
        context, target = self.make_context(), self.new_target()
        self.provision(adapter, context, target)
        adapter.submit(context, [self.display_request(adapter, target)])
        cached = adapter.query(context, [target], fresh=False)[0]
        assert cached.content is None, "poslední známý stav nesmí sloužit jako potvrzení obsahu"
        if not capabilities.supports_readback:
            assert adapter.query(context, [target], fresh=True)[0].content is None

    # --- HROMADNÉ ČTENÍ PO BRÁNĚ (8A-SCALE-1G) ---------------------------------------------------

    def _gateway_targets(self, count: int, gateway_id: uuid.UUID, store_id: uuid.UUID) -> list[DeviceTarget]:
        targets = []
        for _ in range(count):
            base = self.new_target(store_id=store_id)
            targets.append(DeviceTarget(hardware_id=base.hardware_id, device_id=base.device_id, store_id=store_id,
                                        gateway_id=gateway_id, model=base.model))
        return targets

    def test_gateway_query_is_declared_or_explicitly_unsupported(self, adapter):
        """Bez schopnosti `OperationNotSupported`; se schopností jeden výsledek na target ve stejném pořadí a sémanticky
        totéž, co `query()` — i pro zařízení, které provider nezná, a pro fresh=False."""
        context, gateway_id, store_id = self.make_context(), uuid.uuid4(), uuid.uuid4()
        targets = self._gateway_targets(4, gateway_id, store_id)
        if not adapter.describe().capabilities.supports_gateway_query:
            with pytest.raises(OperationNotSupported):
                adapter.query_gateway(context, gateway_id, targets)
            return
        for target in targets[:3]:
            self.provision(adapter, context, target)            # čtvrtý zůstane providerovi neznámý
        adapter.submit(context, [self.display_request(adapter, targets[0])])
        for fresh in (True, False):
            bulk = adapter.query_gateway(context, gateway_id, targets, fresh=fresh)
            single = adapter.query(context, targets, fresh=fresh)
            assert [r.target for r in bulk] == targets
            for one, many in zip(single, bulk):
                assert (many.outcome_class, many.known, many.reachable, many.device_status, many.error_code,
                        many.confirmation_level) == (one.outcome_class, one.known, one.reachable, one.device_status,
                                                     one.error_code, one.confirmation_level)
                assert (confirmed_content(many), many.content and many.content.checksum) == (
                    confirmed_content(one), one.content and one.content.checksum)
        assert bulk[3].known is False and bulk[3].content is None

    def test_gateway_query_boundaries(self, adapter):
        """Targety jiné gateway = ValueError, prázdná dávka = []; bez schopnosti obojí `OperationNotSupported`."""
        context, foreign = self.make_context(), self._gateway_targets(1, uuid.uuid4(), uuid.uuid4())
        if not adapter.describe().capabilities.supports_gateway_query:
            for targets in (foreign, []):
                with pytest.raises(OperationNotSupported):
                    adapter.query_gateway(context, uuid.uuid4(), targets)
            return
        with pytest.raises(ValueError):
            adapter.query_gateway(context, uuid.uuid4(), foreign)
        assert adapter.query_gateway(context, uuid.uuid4(), []) == []

    # --- KONTEXT / SINGLETON / TAJEMSTVÍ -------------------------------------------------------

    def test_context_does_not_leak_between_calls(self, adapter):
        context_a = self.make_context(correlation_id="corr-tenant-a")
        context_b = self.make_context(correlation_id="corr-tenant-b")
        target_a, target_b = self.new_target(), self.new_target()
        self.provision(adapter, context_a, target_a)
        self.provision(adapter, context_b, target_b)
        request_a, request_b = self.display_request(adapter, target_a), self.display_request(adapter, target_b)

        outcome_a = adapter.submit(context_a, [request_a])[0]
        outcome_b = adapter.submit(context_b, [request_b])[0]
        again_a = adapter.submit(context_a, [self.display_request(adapter, target_a)])[0]

        assert outcome_a.request_id == request_a.request_id and outcome_b.request_id == request_b.request_id
        assert again_a.accepted and outcome_a.accepted and outcome_b.accepted
        if adapter.describe().capabilities.supports_status_query:
            result_a, result_b = adapter.query(context_a, [target_a])[0], adapter.query(context_b, [target_b])[0]
            assert result_a.target == target_a and result_b.target == target_b

    def test_singleton_holds_no_call_state(self, adapter):
        """Na instanci nesmí po volání zůstat nic z kontextu (tenant, prodejna, connection, korelace, tajemství)."""
        context = self.make_context(correlation_id=f"corr-{uuid.uuid4().hex}", credentials=SecretHandle(SECRET))
        target = self.new_target()
        self.provision(adapter, context, target)
        adapter.submit(context, [self.display_request(adapter, target)])
        if adapter.describe().capabilities.supports_status_query:
            adapter.query(context, [target])

        state = repr(getattr(adapter, "__dict__", {}))
        for forbidden in (str(context.tenant_id), str(context.provider_connection_id), context.correlation_id,
                          str(target.store_id), SECRET):
            assert forbidden not in state

    def test_secret_never_leaks_through_repr_or_results(self, adapter):
        handle = SecretHandle(SECRET)
        context, target = self.make_context(credentials=handle), self.new_target()
        self.provision(adapter, context, target)
        outcomes = adapter.submit(context, [self.display_request(adapter, target)])
        results = adapter.query(context, [target]) if adapter.describe().capabilities.supports_status_query else []

        for rendered in (repr(context), str(context), repr(handle), str(handle), repr(outcomes), repr(results)):
            assert SECRET not in rendered
        assert handle.reveal() == SECRET
        with pytest.raises(TypeError):
            pickle.dumps(handle)

    def test_concurrent_calls_keep_their_own_context(self, adapter):
        """Singleton sdílený mezi vlákny: každé volání dostane výsledky právě svých požadavků."""
        jobs = []
        for _ in range(8):
            context, target = self.make_context(), self.new_target()
            self.provision(adapter, context, target)
            jobs.append((context, target, self.display_request(adapter, target)))

        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(lambda job: adapter.submit(job[0], [job[2]]), jobs))

        for (_, _, request), result in zip(jobs, outcomes, strict=True):
            assert len(result) == 1 and result[0].request_id == request.request_id
