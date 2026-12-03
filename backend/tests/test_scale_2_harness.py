"""8A-SCALE-2: vyhodnocení kritérií harnessu 250 000 (perf/scale_gate_2.py) na syntetických souborech výsledků."""
import json
import os

from perf import scale_gate_2


def _write(directory, name, text):
    os.makedirs(os.path.dirname(os.path.join(directory, name)), exist_ok=True)
    with open(os.path.join(directory, name), "w", encoding="utf-8") as handle:
        handle.write(text)


def _expired(at, operations, count=None):
    return json.dumps({"timestamp": at, "message": "hardware_dispatch_leases_expired",
                       "count": count if count is not None else len(operations), "operations": operations})


FLOWS = {"s2": {"since": "2026-10-17T10:00:00+00:00", "until": "2026-10-17T10:10:00+00:00"},
         "s4": {"since": "2026-10-17T11:00:00+00:00", "until": "2026-10-17T11:10:00+00:00"}}


def test_lease_expired_during_broker_outage_counts_from_broker_return(tmp_path):
    directory = str(tmp_path)
    _write(directory, "s4_redis.txt", "down 11:04:00 keys 1\nredis_stopped_at 2026-10-17T11:04:00\n"
                                      "redis_started_at 2026-10-17T11:05:20\nup 11:05:35 keys 1\n")
    _write(directory, "logs/celery_worker_dispatch.jsonl", "\n".join([
        # propadl uprostřed výpadku (11:04:50), vrácen 25 s po návratu brokeru
        _expired("2026-10-17T11:05:45.000+00:00", [{"id": "a", "status": "DISPATCHING", "owner": "dispatcher:x:1",
                                                    "expired_at": "2026-10-17T11:04:50+00:00"}], count=3),
        # mimo výpadek: vrácen 4 s po propadnutí
        _expired("2026-10-17T10:05:04.000+00:00", [{"id": "b", "status": "SUBMITTED", "owner": "host:2",
                                                    "expired_at": "2026-10-17T10:05:00+00:00"}]),
    ]) + "\n")
    result = scale_gate_2.lease_recovery(directory, FLOWS, grace_s=60)
    assert result["expired_total"] == 4 and result["listed"] == 2
    assert result["by_scenario"] == {"s4": 3, "s2": 1}
    assert result["max_delay_after_recoverable_s"] == 25.0
    assert result["worst"]["operation"]["id"] == "a"


def test_lease_recovered_late_exceeds_grace(tmp_path):
    directory = str(tmp_path)
    _write(directory, "logs/celery_worker_dispatch.jsonl", _expired(
        "2026-10-17T10:07:00.000+00:00", [{"id": "c", "status": "DISPATCHING", "owner": "dispatcher:x:1",
                                           "expired_at": "2026-10-17T10:05:00+00:00"}]) + "\n")
    result = scale_gate_2.lease_recovery(directory, FLOWS, grace_s=60)
    assert result["max_delay_after_recoverable_s"] == 120.0 > result["grace_s"]


def test_no_expired_lease_means_no_delay(tmp_path):
    result = scale_gate_2.lease_recovery(str(tmp_path), FLOWS, grace_s=60)
    assert result["expired_total"] == 0 and result["max_delay_after_recoverable_s"] is None


def test_storage_and_s9_interference(tmp_path):
    directory = str(tmp_path)
    _write(directory, "storage.txt", "db_size_bytes 123\npg_wal_bytes 456\nwal_lsn 1/A\ntable esl_devices 789\n")
    assert scale_gate_2.storage(directory) == {"db_size_bytes": 123, "pg_wal_bytes": 456, "wal_lsn": "1/A",
                                               "tables": {"esl_devices": 789}}

    def finished(end, ms):
        return json.dumps({"timestamp": end, "message": "periodic_task_finished",
                           "task_name": "app.worker.poll_device_states", "duration_ms": ms})
    _write(directory, "logs/celery_worker_polling.jsonl", "\n".join([
        finished("2026-10-17T12:02:00+00:00", 120000),   # v okně S9
        finished("2026-10-17T13:02:00+00:00", 90000),    # mimo vlny
    ]) + "\n")
    _write(directory, "s9_poll.txt", "poll_requested_at 2026-10-17T12:00:00 waited_for_free_poll_s 3\n")
    s9 = {"since": "2026-10-17T12:00:00+00:00", "until": "2026-10-17T12:10:00+00:00", "throughput_confirmed_per_s": 60.0}
    out = scale_gate_2.s9_interference(directory, {"s2": {**FLOWS["s2"], "throughput_confirmed_per_s": 80.0}}, s9)
    assert out["poll_pass_ms_overlapping_s9"] == [120000] and out["poll_pass_ms_quiet"] == [90000]
    assert out["s9_throughput_per_s"] == 60.0 and out["s2_throughput_per_s"] == 80.0
    assert out["poll_requested"].startswith("poll_requested_at")
