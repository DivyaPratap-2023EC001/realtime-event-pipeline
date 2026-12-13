import pytest
from pydantic import ValidationError

from shared.schemas import EventBatch, TelemetryEvent
from worker.detector import HybridAnomalyDetector


def make_event(
    event_id: str,
    device_id: str = "node-0001",
    cpu: float = 38.0,
    mem: float = 52.0,
    lat: float = 28.0,
    err: float = 0.01,
    tx: int = 150,
) -> TelemetryEvent:
    return TelemetryEvent(
        event_id=event_id,
        device_id=device_id,
        cpu_pct=cpu,
        memory_pct=mem,
        latency_ms=lat,
        error_rate=err,
        tx_volume=tx,
    )


def test_schema_rejects_out_of_bounds():
    with pytest.raises(ValidationError):
        make_event("bad-cpu", cpu=105.0)
    with pytest.raises(ValidationError):
        make_event("bad-err", err=1.5)


def test_batch_schema_accepts_valid_events():
    batch = EventBatch(events=[make_event("e1"), make_event("e2")])
    assert len(batch.events) == 2


def test_detector_baseline_passes_cleanly():
    detector = HybridAnomalyDetector()
    events = [make_event(f"norm-{i}", cpu=36.0 + (i % 4), lat=25.0 + (i % 5)) for i in range(25)]
    results = detector.score_batch(events)
    assert all(not r.is_anomaly for r in results)


def test_detector_flags_hybrid_and_preserves_clean_baseline():
    detector = HybridAnomalyDetector()
    baseline = [make_event(f"base-{i}", cpu=37.0, mem=50.0, lat=26.0, err=0.01) for i in range(15)]
    assert all(not r.is_anomaly for r in detector.score_batch(baseline))

    spike = make_event("spike-1", cpu=98.5, mem=94.0, lat=820.0, err=0.45, tx=10)
    res = detector.score_batch([spike])[0]
    assert res.is_anomaly is True
    assert res.detector == "hybrid"
    assert "zscore" in res.reason and "isoforest" in res.reason
    assert len(detector._history["node-0001"]) == 15


def test_detector_flags_device_specific_zscore_shift():
    detector = HybridAnomalyDetector()
    warm = [make_event(f"w-{i}", device_id="quiet-node", cpu=20.0, mem=45.0, lat=20.0) for i in range(15)]
    detector.score_batch(warm)

    shift = make_event("shift-1", device_id="quiet-node", cpu=62.0, mem=45.0, lat=20.0)
    res = detector.score_batch([shift])[0]
    assert res.is_anomaly is True
    assert res.detector in ("zscore", "hybrid")