"""8A-SCALE-2F — vyhodnocení harnessu (perf/scale_gate_2f.py): pravidlo dvou běhů pro časové metriky po scénářích,
invarianty v obou bězích, paměť backendu během importu S7. Bez DB a bez stacku — jen soubory výsledků."""
import json

from perf import scale_gate_2f, scale_report

GATES = {"hard": [{"id": "dispatch_queue_wait_p95", "max_ms": 1000, "scenarios": ["s1", "s2"]},
                  {"id": "no_lock_wait_over_1s"}, {"id": "dispatcher_tick_p95_1f", "max_ms": 400},
                  {"id": "no_duplicate_physical_submits"}, {"id": "summaries_match_reality"}]}


def _check(gate_id, status, value=None):
    return {"id": gate_id, "status": status, "value": value or {}}


def test_whole_run_time_metric_fails_only_when_both_runs_fail():
    for first, second, expected in (("FAIL", "PASS", "PASS"), ("FAIL", "FAIL", "FAIL"), ("PASS", "FAIL", "PASS"),
                                    ("FAIL", None, "FAIL")):
        checks = [_check("dispatcher_tick_p95_1f", first, {"p95_ms": 1})]
        second_checks = [_check("dispatcher_tick_p95_1f", second, {"p95_ms": 2})] if second else []
        scale_gate_2f.combine_runs(checks, second_checks, GATES)
        assert checks[0]["status"] == expected, (first, second)
        assert checks[0]["value"]["run1_status"] == first


def test_per_scenario_rule_lets_only_scenarios_of_both_runs_be_rescued():
    run1 = {"s1": {"samples_over_1s": 0}, "s2": {"samples_over_1s": 2}, "s4": {"samples_over_1s": 1}, "s9": {"samples_over_1s": 1}}
    run2 = {"s1": {"samples_over_1s": 0}, "s2": {"samples_over_1s": 0}, "s9": {"samples_over_1s": 3}}
    checks = [_check("no_lock_wait_over_1s", "FAIL", run1)]
    scale_gate_2f.combine_runs(checks, [_check("no_lock_wait_over_1s", "FAIL", run2)], GATES)
    # s2 zachránil běh 2; s4 běh 2 nemá (rozhoduje běh 1); s9 překročen v obou
    assert checks[0]["status"] == "FAIL"
    assert checks[0]["value"]["failed_in_both_or_only_run"] == ["s4", "s9"]
    assert checks[0]["value"]["scenarios_only_in_run1"] == ["s4"]
    waits1 = {"s1": {"p95": 200}, "s2": {"p95": 5000}}
    checks = [_check("dispatch_queue_wait_p95", "FAIL", waits1)]
    scale_gate_2f.combine_runs(checks, [_check("dispatch_queue_wait_p95", "PASS", {"s1": {"p95": 10}, "s2": {"p95": 16}})], GATES)
    assert checks[0]["status"] == "PASS"


def test_invariants_stay_single_run_and_summaries_must_hold_in_both_runs():
    checks = [_check("no_duplicate_physical_submits", "FAIL"), _check("summaries_match_reality", "PASS")]
    scale_gate_2f.combine_runs(checks, [_check("no_duplicate_physical_submits", "PASS"),
                                        _check("summaries_match_reality", "FAIL")], GATES)
    assert [c["status"] for c in checks] == ["FAIL", "FAIL"]


def test_worker_memory_uses_sample_from_10th_minute_not_epoch_sample(tmp_path):
    # Běh 5: první řádek souboru měl t = epocha (prázdný started_epoch) a startovní paměť 263 MiB.
    (tmp_path / "docker-stats.csv").write_text(
        "t,container,cpu_pct,mem_mib\n1792345401,esl-scale-celery_worker-1,0.1,263.0\n"
        "38,esl-scale-celery_worker-1,5.0,300.0\n630,esl-scale-celery_worker-1,5.0,377.0\n"
        "601,esl-scale-celery_worker-1,5.0,375.0\n5611,esl-scale-celery_worker-1,5.0,407.0\n", encoding="utf-8")
    entry = scale_report.memory(str(tmp_path))["celery_worker-1"]
    assert entry["mem_mib_at_10min"] == 375.0 and entry["mem_mib_end"] == 407.0
    assert entry["growth_pct"] == 8.5 and entry["duration_s"] == 5611 and entry["samples"] == 4


def test_backend_memory_during_upload(tmp_path):
    (tmp_path / "s7-backend-mem.csv").write_text(
        "utc,mem_mib\n2026-10-18T10:00:00,400.0\n2026-10-18T10:00:02,410.0\n2026-10-18T10:00:04,455.5\n"
        "2026-10-18T10:00:06,430.0\n2026-10-18T10:00:30,900.0\n", encoding="utf-8")
    s7 = {"upload_started": "2026-10-18T10:00:01+00:00", "upload_finished": "2026-10-18T10:00:07+00:00"}
    result = scale_gate_2f._backend_memory(str(tmp_path), s7, 100)
    assert result["ok"] and result["before_mib"] == 400.0 and result["growth_mib"] == 55.5 and result["samples_during"] == 3
    assert not scale_gate_2f._backend_memory(str(tmp_path), s7, 50)["ok"]
    assert not scale_gate_2f._backend_memory(str(tmp_path), None, 100)["ok"]


def test_new_checks_read_sumchecks_and_s7(tmp_path):
    gates = {"hard": [{"id": "recompute_p95_half_period", "max_ms": 30000},
                      {"id": "backend_memory_stable_during_import", "max_growth_mib": 100}, {"id": "s7_single_file"}]}
    (tmp_path / "logs").mkdir()
    for name, matched in (("s1", True), ("s2", False)):
        (tmp_path / f"sumcheck-{name}.json").write_text(json.dumps({"matched": matched, "attempts": []}), encoding="utf-8")
    (tmp_path / "s7.json").write_text(json.dumps({"via_api": True, "whole_file_rejected": None, "import_parts": 1,
                                                  "csv_rows": 10, "import": {"rows_total": 10, "rows_rejected": 0}}),
                                      encoding="utf-8")
    checks = {c["id"]: c for c in scale_gate_2f.new_checks(str(tmp_path), {"s1": {}, "s2": {}}, gates,
                                                            {"recompute_store_summaries": [1000, 2000]})}
    assert checks["summaries_match_reality"]["status"] == "FAIL"           # po S2 nesouhlasí
    assert checks["recompute_p95_half_period"]["status"] == "PASS"
    assert checks["summary_transactions_under_1s"]["status"] == "PASS"
    assert checks["s7_single_file"]["status"] == "PASS"
    assert checks["backend_memory_stable_during_import"]["status"] == "FAIL"   # chybí vzorky paměti


def test_store_has_work_only_from_its_first_eligible_operation():
    # ADR 8A-SCALE-2F/15: prodejna A má první způsobilou operaci až v 70 s (render části dávky), B od 5 s.
    from datetime import datetime, timedelta, timezone

    from perf import scale_run

    since = datetime(2026, 10, 21, 20, 0, tzinfo=timezone.utc)
    at = lambda s: since + timedelta(seconds=s)  # noqa: E731
    work = {"A": [at(170)], "B": [at(170)], "C": [at(170)]}
    finished = {"A": {1, 2}, "B": {0, 2}}       # A nic v okně 0, B nic v okně 1, C nikdy nebyl způsobilý
    raw, _ = scale_run.starved_windows(work, finished, 3, since)
    assert raw == 1 + 1 + 2                      # původní definice: od startu scénáře
    first = scale_run.first_eligible_offsets([(5.0, {"B"}), (10.0, {"B"}), (70.0, {"A", "B"})])
    assert first == {"B": 5.0, "A": 70.0}
    fixed, worst = scale_run.starved_windows(work, finished, 3, since, {k: at(v) for k, v in first.items()})
    # A: okno 0 začíná před první způsobilostí -> nepočítá se; okno 1 (60–120 s) také začíná před 70 s. B: okno 1 ano.
    assert (fixed, worst) == (1, {"B": 1})


def test_report_lists_time_metrics_rescued_by_the_second_run_as_watched_points():
    checks = [
        _check("periodic_no_long_transaction", "PASS", {"run1_status": "FAIL", "run2_status": "PASS",
                                                        "run1": {"by_task": {"dispatch_hardware_operations": {"max_ms": 2045}}},
                                                        "run2": {"by_task": {}}}),
        # běh 2 scénář nemá (S8) -> rozhoduje běh 1, není sledovaný bod
        _check("summary_recompute", "PASS", {"run1_status": "PASS", "run2_status": "FAIL", "run1": {"max": 2466}, "run2": None}),
        _check("no_lock_wait_over_1s", "PASS", {"run1_status": "PASS", "run2_status": "FAIL", "run1": {}, "run2": {},
                                                "scenarios_only_in_run1": ["s3"]}),
        _check("no_starved_store", "FAIL", {"s1": {}}),
    ]
    watched = scale_report.watched_points(checks)
    assert [(w["id"], w["failed_run"]) for w in watched] == [("periodic_no_long_transaction", "run1")]
    assert watched[0]["failed_value"]["by_task"]["dispatch_hardware_operations"]["max_ms"] == 2045
