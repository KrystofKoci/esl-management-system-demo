"""Harness po 3. závazném běhu: watched_points vynechává běh 2 PO SCÉNÁŘÍCH (jen chybějící scénář), ne celé kritérium.
Regrese nad uloženými výsledky v repozitáři (bez DB a bez stacku)."""
import json
import os

import pytest

from perf import scale_report

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "..", "perf", "results", "scale-2f")
GATES = json.load(open(os.path.join(HERE, "..", "perf", "gates", "scale-2f.json"), encoding="utf-8"))


def _watched(run: str) -> list:
    directory = os.path.join(RESULTS, run)
    summary = json.load(open(os.path.join(directory, "summary.json"), encoding="utf-8"))
    return scale_report.watched_points(summary["hard"], GATES, scale_report.run2_scenarios_of(directory))


def _needs(run: str):
    return pytest.mark.skipif(not os.path.isfile(os.path.join(RESULTS, run, "summary.json")),
                              reason="performance results are not included in the public copy")


@_needs("250000")
def test_third_binding_run_reports_the_lock_wait_of_run2_s1():
    assert scale_report.run2_scenarios_of(os.path.join(RESULTS, "250000")) == ["s1", "s2", "s9"]
    lock = [w for w in _watched("250000") if w["id"] == "no_lock_wait_over_1s"]
    assert [(w["failed_run"], w["failed_scenarios"]) for w in lock] == [("run2", ["s1"])]
    assert lock[0]["failed_value"]["s1"] == {"samples_over_1s": 1, "longest_s": 1.1}


@_needs("250000-binding2")
def test_binding2_run2_does_not_flag_criteria_of_scenarios_it_does_not_have():
    flagged = {(w["id"], w["failed_run"]) for w in _watched("250000-binding2")}
    assert ("lost_chunk_recovered_in_2min", "run2") not in flagged
    assert ("lease_recovery_bounded", "run2") not in flagged
    assert ("periodic_no_long_transaction", "run1") in flagged


def _lock_check(run1: dict, run2: dict) -> dict:
    return {"id": "no_lock_wait_over_1s", "status": "PASS",
            "value": {"run1_status": "FAIL" if any(v["samples_over_1s"] for v in run1.values()) else "PASS",
                      "run2_status": "FAIL" if any(v["samples_over_1s"] for v in run2.values()) else "PASS",
                      "run1": run1, "run2": run2}}


def test_scenario_missing_in_run2_is_skipped_but_shared_scenario_is_not():
    over, ok = {"samples_over_1s": 2, "longest_s": 1.4}, {"samples_over_1s": 0, "longest_s": 0.0}
    # S4 překročen jen v běhu 1 a běh 2 ho nemá -> to není sledovaný bod (rozhoduje běh 1 = FAIL celého kritéria).
    assert scale_report.watched_points([_lock_check({"s1": ok, "s4": over}, {"s1": ok})], GATES) == []
    # S1 překročen v běhu 1, v běhu 2 v mezích -> sledovaný bod běhu 1.
    watched = scale_report.watched_points([_lock_check({"s1": over, "s4": ok}, {"s1": ok})], GATES)
    assert [(w["failed_run"], w["failed_scenarios"]) for w in watched] == [("run1", ["s1"])]
