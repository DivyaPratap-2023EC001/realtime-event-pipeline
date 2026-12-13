from collections import defaultdict, deque
from dataclasses import dataclass
import numpy as np
from sklearn.ensemble import IsolationForest

from shared.schemas import TelemetryEvent

# Minimum std floor prevents false positives when a device emits steady values
MIN_STD = {
    "cpu_pct": 3.0,
    "memory_pct": 3.0,
    "latency_ms": 6.0,
    "error_rate": 0.015,
}
ZSCORE_THRESHOLD = 3.5
ZSCORE_MIN_SAMPLES = 10
IF_SCORE_THRESHOLD = -0.08


@dataclass
class AnomalyResult:
    is_anomaly: bool
    detector: str
    score: float
    reason: str


class HybridAnomalyDetector:
    """Combines fast per-device rolling Z-score with batched Isolation Forest on CPU."""

    def __init__(self, window_size: int = 100, refit_every: int = 2000) -> None:
        self.window_size = window_size
        self.refit_every = refit_every
        self._history: dict[str, deque[tuple[float, float, float, float]]] = defaultdict(
            lambda: deque(maxlen=window_size)
        )
        self._clean_buffer: deque[list[float]] = deque(maxlen=4000)
        self._events_since_refit = 0

        self._model = IsolationForest(
            n_estimators=100,
            contamination=0.02,
            random_state=42,
            n_jobs=1,
        )
        self._fit_baseline()

    def _fit_baseline(self) -> None:
        """Fit initial model on realistic baseline server/payment telemetry."""
        rng = np.random.default_rng(42)
        n = 2000
        baseline = np.column_stack([
            np.clip(rng.normal(38.0, 10.0, n), 5.0, 75.0),     # cpu_pct
            np.clip(rng.normal(52.0, 9.0, n), 15.0, 80.0),     # memory_pct
            np.clip(rng.normal(28.0, 10.0, n), 5.0, 85.0),     # latency_ms
            np.clip(rng.normal(0.01, 0.008, n), 0.0, 0.05),    # error_rate
            np.clip(rng.normal(150.0, 35.0, n), 30.0, 320.0),  # tx_volume
        ])
        self._model.fit(baseline)

    @staticmethod
    def _to_features(event: TelemetryEvent) -> list[float]:
        return [
            event.cpu_pct,
            event.memory_pct,
            event.latency_ms,
            event.error_rate,
            float(event.tx_volume),
        ]

    def _check_zscore(self, event: TelemetryEvent) -> tuple[bool, float, str]:
        hist = self._history[event.device_id]
        current = (event.cpu_pct, event.memory_pct, event.latency_ms, event.error_rate)
        if len(hist) < ZSCORE_MIN_SAMPLES:
            return False, 0.0, ""

        arr = np.asarray(hist, dtype=np.float64)
        means = arr.mean(axis=0)
        stds = arr.std(axis=0)

        names = ("cpu_pct", "memory_pct", "latency_ms", "error_rate")
        max_z = 0.0
        offender = ""
        offender_val = 0.0
        for idx, name in enumerate(names):
            floor_std = max(float(stds[idx]), MIN_STD[name])
            z = abs(current[idx] - float(means[idx])) / floor_std
            if z > max_z:
                max_z = z
                offender = name
                offender_val = current[idx]

        if max_z >= ZSCORE_THRESHOLD:
            return True, round(max_z, 3), f"{offender}={offender_val:.2f} (z={max_z:.2f})"
        return False, round(max_z, 3), ""

    def score_batch(self, events: list[TelemetryEvent]) -> list[AnomalyResult]:
        if not events:
            return []

        X = np.asarray([self._to_features(ev) for ev in events], dtype=np.float64)
        if_scores = self._model.decision_function(X)

        results: list[AnomalyResult] = []
        for ev, if_score in zip(events, if_scores):
            z_hit, z_val, z_reason = self._check_zscore(ev)
            if_score_f = round(float(if_score), 4)
            if_hit = if_score_f < IF_SCORE_THRESHOLD

            if z_hit and if_hit:
                results.append(AnomalyResult(
                    is_anomaly=True,
                    detector="hybrid",
                    score=z_val,
                    reason=f"zscore({z_reason}) + isoforest(score={if_score_f})",
                ))
            elif z_hit:
                results.append(AnomalyResult(
                    is_anomaly=True,
                    detector="zscore",
                    score=z_val,
                    reason=f"zscore({z_reason})",
                ))
            elif if_hit:
                results.append(AnomalyResult(
                    is_anomaly=True,
                    detector="isolation_forest",
                    score=abs(if_score_f),
                    reason=f"isoforest(score={if_score_f}, cpu={ev.cpu_pct:.1f}%, lat={ev.latency_ms:.1f}ms, err={ev.error_rate:.2f})",
                ))
            else:
                results.append(AnomalyResult(
                    is_anomaly=False,
                    detector="none",
                    score=if_score_f,
                    reason="",
                ))
                # Only append clean points to history & refit buffer so anomalies don't poison baselines
                self._history[ev.device_id].append(
                    (ev.cpu_pct, ev.memory_pct, ev.latency_ms, ev.error_rate)
                )
                self._clean_buffer.append(self._to_features(ev))
                self._events_since_refit += 1

        # Periodically adapt IsolationForest to live traffic distribution
        if self._events_since_refit >= self.refit_every and len(self._clean_buffer) >= 1000:
            self._model.fit(np.asarray(self._clean_buffer, dtype=np.float64))
            self._events_since_refit = 0

        return results