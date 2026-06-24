"""Sliding-window quantile anomaly detector (per-cell online speed monitor).

Keeps the last `window` speeds for a cell and flags a value that falls below the
window's low quantile or above its high quantile. Robust (no Gaussian assumption) and
intuitive for the domain: a speed below the cell's recent p10 is congestion, above p90
an incident. O(window) update, O(window) memory per cell, which is bounded.

Interface mirrors the other detectors: update(value) feeds one observation, score(value)
is a normalised distance past the nearest quantile band, is_anomaly(value) thresholds it.
"""
import pickle
from collections import deque


class QuantileDetector:
    """
    window  number of recent values retained per cell.
    q_low / q_high  the lower / upper quantiles defining the normal band.
    k       a value is anomalous when it is more than k*(band width) outside the band;
            k=0 flags anything outside [q_low, q_high].
    warmup  observations before scoring is trusted.
    """

    def __init__(self, window: int = 200, q_low: float = 0.05, q_high: float = 0.95,
                 k: float = 1.0, warmup: int = 20):
        self.window = window
        self.q_low = q_low
        self.q_high = q_high
        self.k = k
        self.warmup = warmup
        self._buf: deque = deque(maxlen=window)

    def _quantile(self, srt, q):
        if not srt:
            return 0.0
        i = min(len(srt) - 1, max(0, int(q * (len(srt) - 1))))
        return srt[i]

    def score(self, value: float) -> float:
        """How far outside the [q_low, q_high] band, in band-widths (0 inside)."""
        if len(self._buf) < self.warmup:
            return 0.0
        srt = sorted(self._buf)
        lo = self._quantile(srt, self.q_low)
        hi = self._quantile(srt, self.q_high)
        band = hi - lo
        if band <= 1e-9:
            band = 1.0
        if value < lo:
            return (lo - value) / band
        if value > hi:
            return (value - hi) / band
        return 0.0

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) > self.k

    def update(self, value: float) -> None:
        self._buf.append(value)

    def reset(self) -> None:
        self._buf.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "QuantileDetector":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"QuantileDetector(window={self.window}, q=[{self.q_low},{self.q_high}])"
