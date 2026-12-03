"""
E2E-2: E2E_FAST_SCHEDULE — zkrácené beat intervaly účinné JEN při ENVIRONMENT=e2e,
production guard flag odmítne, dev/prod schedule beze změny, fingerprint odpovídá
runtime schedule.
"""
from celery.schedules import crontab

from app.core.config import Settings
from app.core.production_guard import validate_production_config
from app.services import ops_service
from app.worker import build_beat_schedule, celery_app

PROD_OK = dict(
    ENVIRONMENT="production", DEBUG=False, MFA_REQUIRED_FOR_ADMINS=True, RETENTION_ENABLED=True,
    JWT_SECRET_KEY="k" * 48,
    DATABASE_URL="postgresql+psycopg2://esl:Str0ngPassw0rdXyz123@db:5432/esl",
    REDIS_URL="redis://:Str0ngRedisPass123@redis:6379/0",
    CELERY_BROKER_URL="redis://:Str0ngRedisPass123@redis:6379/0",
    CELERY_RESULT_BACKEND="redis://:Str0ngRedisPass123@redis:6379/1",
    CORS_ORIGINS=[], INTEGRATION_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
)

ENTRIES = {
    "activate-scheduled-prices-every-minute",
    "poll-device-states-every-5-minutes",
    "reconcile-promotion-prices-every-minute",
    "recover-stale-retrying-items-every-minute",
    "reconcile-campaign-render-state-every-minute",
    "dispatch-notifications-every-30-seconds",
    "cleanup-refresh-sessions-hourly",  # SEC-PROD-4
    "redispatch-stale-queued-items-every-minute",  # PERF-2C
    "evaluate-gateway-health",  # 8A-2B-8
    "dispatch-hardware-operations",  # 8A-2B-7 (nahrazuje recover-hardware-operations-every-minute z 8A-2B-6)
    "recompute-store-summaries",  # 8A-2B-9
    "gc-rendered-artifacts-hourly",  # 8A-2B-10
    "compare-pos-prices",  # 8A-2B-11
    "sweep-callback-inbox",  # 8A-2B-11
    "apply-price-data-retention-daily",  # 8A-2B-11
    "apply-privacy-retention-daily",  # 8A-2B-12B
    "observe-selling-prices",  # 8A-2B-11B
    "apply-operational-retention-daily",  # 8A-SCALE-1G
}


def _intervals(schedule: dict) -> dict[str, str]:
    return {name: ops_service.describe_schedule(e["schedule"]) for name, e in schedule.items()}


def test_default_schedule_is_unchanged_crontab():
    sched = build_beat_schedule("development", False)
    assert set(sched) == ENTRIES
    for name, entry in sched.items():
        if name == "dispatch-notifications-every-30-seconds":
            assert entry["schedule"] == 30.0
        elif name == "evaluate-gateway-health":
            assert entry["schedule"] == 30.0  # 8A-2B-8: HW_HEALTH_EVALUATE_SECONDS
        elif name == "dispatch-hardware-operations":
            assert entry["schedule"] == 5.0  # 8A-2B-7: tick dispatcheru (HW_DISPATCH_TICK_SECONDS)
        elif name == "recompute-store-summaries":
            assert entry["schedule"] == 60.0  # 8A-2B-9: STORE_SUMMARY_INTERVAL_SECONDS
        elif name == "compare-pos-prices":
            assert entry["schedule"] == 300.0  # 8A-2B-11: POS_COMPARE_INTERVAL_SECONDS (default 5 min)
        elif name == "sweep-callback-inbox":
            assert entry["schedule"] == 30.0  # 8A-2B-11: INBOX_SWEEP_INTERVAL_SECONDS
        elif name == "observe-selling-prices":
            assert entry["schedule"] == 60.0  # 8A-2B-11B: PRICE_HISTORY_INTERVAL_SECONDS
        elif name == "redispatch-stale-queued-items-every-minute":
            assert entry["schedule"] == 30.0  # 8A-SCALE-1F: ESL_UPDATE_SWEEP_SECONDS (ztracená část dávky do 2 minut)
        else:
            assert isinstance(entry["schedule"], crontab)
    assert sched["poll-device-states-every-5-minutes"]["schedule"] == crontab(minute="*/5")
    assert sched["cleanup-refresh-sessions-hourly"]["schedule"] == crontab(minute="17")
    assert sched["gc-rendered-artifacts-hourly"]["schedule"] == crontab(minute="41")


def test_fast_flag_ignored_outside_e2e():
    base = _intervals(build_beat_schedule("development", False))
    for env in ("development", "production", "test", "staging", ""):
        assert _intervals(build_beat_schedule(env, True)) == base


def test_e2e_without_flag_is_standard_schedule():
    assert _intervals(build_beat_schedule("e2e", False)) == _intervals(build_beat_schedule("development", False))


def test_e2e_fast_intervals():
    sched = build_beat_schedule(" E2E ", True)
    assert set(sched) == ENTRIES
    assert sched["reconcile-campaign-render-state-every-minute"]["schedule"] == 10.0
    assert sched["reconcile-promotion-prices-every-minute"]["schedule"] == 10.0
    assert sched["activate-scheduled-prices-every-minute"]["schedule"] == 10.0
    assert sched["poll-device-states-every-5-minutes"]["schedule"] == 15.0
    assert sched["recover-stale-retrying-items-every-minute"]["schedule"] == 30.0
    assert sched["dispatch-notifications-every-30-seconds"]["schedule"] == 30.0
    assert sched["redispatch-stale-queued-items-every-minute"]["schedule"] == 30.0
    assert sched["dispatch-hardware-operations"]["schedule"] == 2.0
    assert sched["evaluate-gateway-health"]["schedule"] == 5.0
    # Názvy tasků stejné — mění se jen intervaly.
    assert {e["task"] for e in sched.values()} == {e["task"] for e in build_beat_schedule("development", False).values()}


def test_fast_schedule_fingerprint_differs_and_is_deterministic():
    dev = ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(build_beat_schedule("development", False)))
    fast1 = ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(build_beat_schedule("e2e", True)))
    fast2 = ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(build_beat_schedule("e2e", True)))
    assert fast1 == fast2
    assert fast1 != dev


def test_runtime_schedule_matches_builder_for_current_settings():
    # API i beat importují app.worker se stejným env -> expected == runtime fingerprint.
    from app.core.config import settings
    expected = build_beat_schedule(settings.ENVIRONMENT, settings.E2E_FAST_SCHEDULE)
    assert _intervals(celery_app.conf.beat_schedule) == _intervals(expected)
    _, fp = ops_service.expected_schedule(celery_app)
    assert fp == ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(expected))


def test_production_guard_rejects_e2e_fast_schedule():
    assert validate_production_config(Settings(**PROD_OK)) == []
    problems = validate_production_config(Settings(**PROD_OK, E2E_FAST_SCHEDULE=True))
    assert any("E2E_FAST_SCHEDULE" in p for p in problems)


def test_e2e_fast_schedule_default_off():
    assert Settings(ENVIRONMENT="development").E2E_FAST_SCHEDULE is False
