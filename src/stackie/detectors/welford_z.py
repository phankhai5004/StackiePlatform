"""Welford online z-score anomaly detector (per-cell online speed monitor).

Maintains a running mean and variance via Welford's algorithm (numerically stable,
O(1) update/state). Scores values by classic z = |x - mean| / std over the full
history. Unlike EwmaZ this weights all past observations equally, so it is slower to
adapt to genuine baseline shifts but tighter on a stationary cell.
"""
import math
import pickle


class WelfordZ:
    """
    Running mean/variance (Welford 1962). z = |x - mean| / std.

    threshold  z above which a value is flagged (sigma units).
    warmup  observations before scoring is trusted.
    """

    def __init__(self, threshold: float = 3.0, warmup: int = 20):
        self.threshold = threshold
        self.warmup = warmup
        self._n: int = 0
        self._mean: float = 0.0
        self._m2: float = 0.0   # sum of squared deviations

    def _std(self) -> float:
        if self._n < 2:
            return 0.0
        return math.sqrt(self._m2 / (self._n - 1))

    def score(self, value: float) -> float:
        if self._n < self.warmup:
            return 0.0
        std = self._std()
        if std <= 1e-9:
            return 0.0
        return abs(value - self._mean) / std

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.threshold

    def update(self, value: float) -> None:
        self._n += 1
        delta = value - self._mean
        self._mean += delta / self._n
        self._m2 += delta * (value - self._mean)

    def reset(self) -> None:
        self._n = 0
        self._mean = self._m2 = 0.0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "WelfordZ":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"WelfordZ(thr={self.threshold}, n={self._n})"
