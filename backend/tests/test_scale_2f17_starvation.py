"""8A-SCALE-2F ADR 2F/17 — no_starved_store: klouzavé okno 60 s nad vzorky způsobilosti po prodejnách (po 5 s) a
začátky pokusů. Bez DB a bez stacku: umělé časové osy, soubory výsledků v repozitáři a přechodná fixture."""
import csv
import io
import json
import os
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from perf import scale_metrics, scale_report
from perf.scale_run import Sampler

HERE = os.path.dirname(os.path.abspath(__file__))
BINDING2 = os.path.join(HERE, "..", "perf", "results", "scale-2f", "250000-binding2")
FIXTURE = os.path.join(HERE, "fixtures", "scale_2f17_binding2_run1")
STEP, END = 5.0, 300.0


def _needs(path):
    return pytest.mark.skipif(not os.path.isfile(path), reason="performance results are not included in the public copy")


def _timeline(eligible_at, *, until=END, store="A"):
    """Vzorky po 5 s od 0 do `until`; prodejna je způsobilá (1 operace) ve vzorcích, kde eligible_at(t) platí."""
    samples, t = [], 0.0
    while t < until:
        samples.append((t, {store: 1} if eligible_at(t) else {}))
        t += STEP
    return samples


def _starved(eligible_at, attempts, **kwargs):
    return scale_metrics.starvation_2f17(_timeline(eligible_at), {"A": sorted(attempts)}, END, **kwargs)


def test_late_arrival_eligible_at_110_first_attempt_at_112_is_not_starved():
    result = _starved(lambda t: t >= 110, [112.0, *range(122, 300, 10)])
    assert result["starved_windows"] == 0 and result["starved_positions"] == 0
    assert result["stores_ever_eligible"] == 1


def test_store_without_due_work_between_60_and_120_is_not_starved():
    # dokončení před i po mezeře (pokusy 0–50 a od 120), mezi 60 a 120 s nic splatného (binding2 běh 1, okno 1)
    result = _starved(lambda t: t < 60 or t >= 120, [*range(0, 60, 10), *range(120, 300, 10)])
    assert result["starved_windows"] == 0


def test_store_eligible_from_60_to_130_without_any_attempt_starves_once():
    result = _starved(lambda t: 60 <= t <= 130, [*range(0, 60, 10), *range(140, 300, 10)])
    # pozice 60, 65, …, 80 (okno [t, t+60) bez pokusu: pokus v 50 a 140) = jedna epizoda
    assert result["starved_windows"] == 1 and result["starved_positions"] == 5
    assert result["starved_stores"] == 1 and result["longest_starvation_s"] == 80.0
    assert result["examples"] == [{"store_id": "A", "from_utc": 60.0}]


def test_eligible_in_two_samples_with_attempt_in_the_third_is_not_starved():
    result = _starved(lambda t: t in (60.0, 65.0), [*range(0, 60, 10), 70.0, *range(80, 300, 10)])
    assert result["starved_windows"] == 0
    # stejná osa bez pokusu v 70 s: okno od 60 s by hladovělo — test rozlišuje
    assert _starved(lambda t: t in (60.0, 65.0), [*range(0, 60, 10), *range(130, 300, 10)])["starved_windows"] == 1


def test_attempt_without_completion_counts_as_served():
    # způsobilá 55 a 60 s, pokus (dispatch) v 62 s, lease drží do 122 s (nezpůsobilá), pak znovu způsobilá, pokus v 132 s
    eligible = lambda t: t in (55.0, 60.0, 125.0, 130.0)  # noqa: E731
    assert _starved(eligible, [*range(0, 50, 10), 62.0, 132.0, *range(142, 300, 10)])["starved_windows"] == 0
    assert _starved(eligible, [*range(0, 50, 10), 132.0, *range(142, 300, 10)])["starved_windows"] == 1


def test_window_overlapping_a_scenario_pause_is_reported_but_not_counted():
    eligible, attempts = (lambda t: 60 <= t <= 130), [*range(0, 60, 10), *range(140, 300, 10)]
    result = _starved(eligible, attempts, pauses=[(100.0, 110.0)])
    assert result["starved_windows"] == 0 and result["positions_excluded_by_pause"] == 5


@_needs(os.path.join(BINDING2, "s4_redis.txt"))
def test_s4_pause_comes_from_the_scenario_file_from_down_to_redis_start():
    pauses = scale_metrics.scenario_pauses(BINDING2, "s4_redis.txt")
    utc = lambda s: datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()  # noqa: E731
    assert pauses == [(utc("2026-10-22T17:30:43"), utc("2026-10-22T17:32:07"))]
    assert scale_metrics.scenario_pauses(BINDING2, None) == []
    assert scale_metrics.scenario_pauses(BINDING2, "neexistuje.txt") is None


def test_eligibility_file_written_by_the_sampler_round_trips(tmp_path):
    handle = io.StringIO()
    writer = csv.writer(handle)
    writer.writerow(scale_metrics.ELIGIBILITY_FIELDS)
    fake = SimpleNamespace(eligibility_samples=0)
    Sampler._write_eligibility(fake, writer, handle, (1000.0, [("B", 0, 4, 1010.0), ("A", 2, 3, 990.5)]))
    Sampler._write_eligibility(fake, writer, handle, (1005.0, []))
    path = tmp_path / "s1-eligibility.csv"
    path.write_text(handle.getvalue(), encoding="utf-8")
    lines = handle.getvalue().splitlines()
    assert lines[0] == "sample,utc,store_id,eligible_ops,queued_ops,oldest_due_utc"
    assert lines[1:] == ["0,1000.000,*,2,7,990.500", "0,1000.000,A,2,3,990.500", "0,1000.000,B,0,4,1010.000", "1,1005.000,*,0,0,"]
    assert scale_metrics.load_eligibility(str(path)) == [(1000.0, {"A": 2, "B": 0}), (1005.0, {})]


def test_metric_without_saved_samples_is_missing_not_zero(tmp_path):
    result = scale_metrics.starvation_2f17_from_files(str(tmp_path), "s1", "2026-10-22T16:27:54+00:00", "2026-10-22T17:13:45+00:00")
    assert result["missing"] == ["s1-eligibility.csv", "s1-attempts.csv.gz"]


def test_transitional_binding2_run1_s1_reconstruction_has_no_starved_window():
    """PŘECHODNÝ test (do prvního běhu s vzorky po prodejnách): binding2 běh 1, S1 — 29 oken podle 2F/15. Fixture je
    rekonstrukce z logu dispatcheru (perf/scale_2f17_simulate.mjs), ne vzorky harnessu; nová definice musí dát 0."""
    meta = json.load(open(os.path.join(FIXTURE, "s1.json"), encoding="utf-8"))
    result = scale_metrics.starvation_2f17_from_files(FIXTURE, "s1", meta["since"], meta["until"])
    assert "missing" not in result
    assert result["samples"] >= 540 and result["stores_ever_eligible"] == 150
    assert result["starved_windows"] == 0 and result["starved_positions"] == 0


@_needs(os.path.join(BINDING2, "summary.json"))
def test_binding2_report_second_run_does_not_flag_whole_mode_criteria_it_cannot_measure():
    summary = json.load(open(os.path.join(BINDING2, "summary.json"), encoding="utf-8"))
    watched = scale_report.watched_points(summary["hard"])
    flagged = {(w["id"], w["failed_run"]) for w in watched}
    assert ("lost_chunk_recovered_in_2min", "run2") not in flagged
    assert ("lease_recovery_bounded", "run2") not in flagged
    assert ("periodic_no_long_transaction", "run1") in flagged          # skutečný sledovaný bod zůstává
