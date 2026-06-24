"""Holt-Winters forecasting-residual anomaly detector (per-cell online speed monitor).

Adds the forecasting family that the z-score detectors lack: it predicts the next value
from a smoothed level (and optional trend and seasonal component) and flags a large
residual. A forecaster that models the cell's expected speed catches anomalies the plain
moving-average detectors miss, and a residual that is large relative to its own recent
spread is the anomaly score.

Memory note: a full daily season at a 10 s slide would need ~8640 seasonal components per
cell, which breaks the bounded-memory premise. We therefore default to the level+trend
form (Holt's linear method, `period=0`), which is bounded (O(1) state per cell) and robust
to the irregular per-cell sampling; a modest season can be enabled for the regularly
sampled public-benchmark series.
"""
import pickle


class HoltWinters:
    """
    alpha   level smoothing; beta trend smoothing; gamma seasonal smoothing.
    period  season length in steps; 0 disables the seasonal term (Holt linear).
    threshold  residual z above which a value is flagged.
    warmup  observations before scoring is trusted.
    """

    def __init__(self, alpha: float = 0.1, beta: float = 0.02, gamma: float = 0.1,
                 period: int = 0, threshold: float = 3.0, warmup: int = 20):
        self.alpha = alpha
        self.beta = beta
        self.gamma = gamma
        self.period = period
        self.threshold = threshold
        self.warmup = warmup
        self._level = None
        self._trend = 0.0
        self._season = [0.0] * period if period > 0 else []
        self._t = 0
        # EWMA of |residual| as the residual scale (robust, bounded)
        self._res_scale = 0.0

    def _forecast(self) -> float:
        if self._level is None:
            return 0.0
        s = self._season[self._t % self.period] if self.period > 0 else 0.0
        return self._level + self._trend + s

    def score(self, value: float) -> float:
        if self._t < self.warmup or self._level is None:
            return 0.0
        resid = abs(value - self._forecast())
        scale = self._res_scale if self._res_scale > 1e-9 else 1.0
        return resid / scale

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.threshold

    def update(self, value: float) -> None:
        if self._level is None:           # initialise on first value
            self._level = value
            self._t += 1
            return
        fc = self._forecast()
        self._res_scale += 0.05 * (abs(value - fc) - self._res_scale)
        prev_level = self._level
        if self.period > 0:
            si = self._t % self.period
            s = self._season[si]
            self._level = self.alpha * (value - s) + (1 - self.alpha) * (self._level + self._trend)
            self._trend = self.beta * (self._level - prev_level) + (1 - self.beta) * self._trend
            self._season[si] = self.gamma * (value - self._level) + (1 - self.gamma) * s
        else:
            self._level = self.alpha * value + (1 - self.alpha) * (self._level + self._trend)
            self._trend = self.beta * (self._level - prev_level) + (1 - self.beta) * self._trend
        self._t += 1

    def reset(self) -> None:
        self._level = None
        self._trend = 0.0
        self._season = [0.0] * self.period if self.period > 0 else []
        self._t = 0
        self._res_scale = 0.0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "HoltWinters":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"HoltWinters(alpha={self.alpha}, period={self.period}, t={self._t})"
