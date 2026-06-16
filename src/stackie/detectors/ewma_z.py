"""EWMA robust z-score anomaly detector (per-cell online speed monitor).

Tracks an exponentially-weighted mean and an EWMA of the mean-absolute-deviation,
giving a robust z-score that adapts to slow baseline drift. Cheap O(1) update,
O(1) state — the "baseline" detector in the sweep, analogous to Space-Saving among
the sketches.

Interface mirrors the sketches: update(value) feeds one observation, score(value)
returns the current anomaly score, is_anomaly(value) thresholds it.
"""
import pickle


class EwmaZ:
    """
    Robust z = |x - mean| / (1.253 * mad), where mad is the EWMA of |x - mean|.
    The 1.253 factor (sqrt(pi/2)) converts mean-abs-deviation of a normal to its
    standard deviation, so `threshold` is interpretable in sigma units.

    alpha   smoothing for both mean and mad (higher = faster adaptation).
    threshold  z above which a value is flagged (default 3.0 sigma).
    warmup  observations before scoring is trusted (returns score 0 until then).
    """

    _MAD_TO_STD = 1.2533  # sqrt(pi/2)

    def __init__(self, alpha: float = 0.02, threshold: float = 3.0, warmup: int = 20):
        self.alpha = alpha
        self.threshold = threshold
        self.warmup = warmup
        self._mean: float = 0.0
        self._mad: float = 0.0
        self._n: int = 0

    def score(self, value: float) -> float:
        """Robust z-score of `value` against the current baseline (no state change)."""
        if self._n < self.warmup:
            return 0.0
        std = self._MAD_TO_STD * self._mad
        if std <= 1e-9:
            return 0.0
        return abs(value - self._mean) / std

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.threshold

    def update(self, value: float) -> None:
        """Fold one observation into the baseline."""
        if self._n == 0:
            self._mean = value
            self._mad = 0.0
        else:
            dev = abs(value - self._mean)
            self._mean += self.alpha * (value - self._mean)
            self._mad += self.alpha * (dev - self._mad)
        self._n += 1

    def reset(self) -> None:
        self._mean = self._mad = 0.0
        self._n = 0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "EwmaZ":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"EwmaZ(alpha={self.alpha}, thr={self.threshold}, n={self._n})"
