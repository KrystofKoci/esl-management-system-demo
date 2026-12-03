"""Diagnostický hook paměti (app/core/memdiag.py): výchozí stav vypnuto, s ESL_MEMDIAG=1 zapisuje vzorek a snapshot."""
import json
import tracemalloc

from app.core import memdiag


def test_disabled_by_default_does_nothing(monkeypatch, tmp_path):
    monkeypatch.delenv("ESL_MEMDIAG", raising=False)
    monkeypatch.setenv("ESL_MEMDIAG_DIR", str(tmp_path))
    assert memdiag.enabled() is False
    assert memdiag.start() is False
    assert list(tmp_path.iterdir()) == []


def test_sample_writes_jsonl_and_snapshot(tmp_path):
    started_here = not tracemalloc.is_tracing()
    if started_here:
        tracemalloc.start(5)
    try:
        first = memdiag.sample(str(tmp_path), 0, None)
        memdiag.sample(str(tmp_path), 1, first)
    finally:
        if started_here:
            tracemalloc.stop()
    lines = next(tmp_path.glob("memdiag-*.jsonl")).read_text(encoding="utf-8").splitlines()
    records = [json.loads(line) for line in lines]
    assert [r["index"] for r in records] == [0, 1]
    for key in ("proc", "threads", "pool", "caches", "gc_top", "sessions", "results", "top_lines", "tracemalloc_current"):
        assert key in records[0], key
    assert "growth_since_first" in records[1] and "growth_since_first" not in records[0]
    assert records[0]["proc"].get("VmRSS", 0) > 0
    assert len(list(tmp_path.glob("snapshot-*-000.tracemalloc"))) == 1
    assert tracemalloc.Snapshot.load(str(next(tmp_path.glob("snapshot-*-001.tracemalloc")))).statistics("lineno")
