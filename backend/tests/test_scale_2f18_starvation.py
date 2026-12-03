"""ADR 8A-SCALE-2F/18 — práh hladovění v sekundách souvislé způsobilosti (ne počtem vzorků) a krok vzorkování.
Bez DB a bez stacku."""
import json
import os

import pytest

from perf import scale_metrics

HERE = os.path.dirname(os.path.abspath(__file__))
END = 300.0


def _timeline(eligible_at, step=5.0, until=END, store="A"):
    samples, t = [], 0.0
    while t < until:
        samples.append((t, {store: 1} if eligible_at(t) else {}))
        t += step
    return samples


def test_ten_seconds_of_eligibility_starves_by_2f17_but_not_by_2f18():
    samples = _timeline(lambda t: 100 <= t < 110)               # 2 vzorky (100, 105) = 5–10 s způsobilosti
    assert scale_metrics.starvation_2f17(samples, {"A": []}, END)["starved_windows"] == 1
    assert scale_metrics.starvation_2f18(samples, {"A": []}, END)["starved_windows"] == 0


def test_fifteen_seconds_of_continuous_eligibility_without_attempt_starves_once():
    samples = _timeline(lambda t: 100 <= t <= 115)
    result = scale_metrics.starvation_2f18(samples, {"A": []}, END)
    assert (result["starved_windows"], result["starved_stores"], result["definition"]) == (1, 1, "ADR 8A-SCALE-2F/18")
    assert scale_metrics.starvation_2f18(samples, {"A": [130.0]}, END)["starved_windows"] == 0   # pokus v okně


def test_threshold_is_in_seconds_independent_of_sampling_step():
    for step in (2.0, 5.0, 7.5):
        assert scale_metrics.starvation_2f18(_timeline(lambda t: 100 <= t <= 125, step), {"A": []}, END)["starved_windows"] == 1
        assert scale_metrics.starvation_2f18(_timeline(lambda t: 100 <= t < 112, step), {"A": []}, END)["starved_windows"] == 0


def test_gap_between_samples_over_max_breaks_continuity():
    gap = [(100.0, {"A": 1}), (120.0, {"A": 1}), (125.0, {"A": 1})]           # 100 -> 120: mezera 20 s > 15 s
    assert scale_metrics.starvation_2f18(gap, {"A": []}, END)["starved_windows"] == 0
    after = gap + [(130.0, {"A": 1}), (135.0, {"A": 1})]                      # od 120 s souvisle 15 s
    result = scale_metrics.starvation_2f18(after, {"A": []}, END)
    assert (result["starved_windows"], result["examples"][0]["from_utc"]) == (1, 120.0)


def test_sampling_step_reports_median_p95_max_and_gaps():
    step = scale_metrics.sampling_step([(0.0, {}), (5.0, {}), (10.0, {}), (30.0, {}), (35.0, {})])
    assert step == {"samples": 5, "median_s": 5.0, "p95_s": 5.0, "max_s": 20.0, "gaps_over_max": 1}


@pytest.mark.skipif(not os.path.isfile(os.path.join(HERE, "..", "perf", "results", "scale-2f", "250000", "summary.json")),
                    reason="performance results are not included in the public copy")
def test_gate_selects_2f18_and_third_run_stays_2f17():
    assert scale_metrics.starvation_definition("scale-2f") == "2F/18"
    assert scale_metrics.starvation_definition("scale-2") == "2F/17"
    summary = json.load(open(os.path.join(HERE, "..", "perf", "results", "scale-2f", "250000", "summary.json"), encoding="utf-8"))
    value = next(c for c in summary["hard"] if c["id"] == "no_starved_store")["value"]
    assert value["definition"] == "ADR 8A-SCALE-2F/17"                    # závazný výsledek 3. běhu se nepřepisuje
