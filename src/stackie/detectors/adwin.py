"""ADWIN adaptive-window anomaly detector (per-cell online speed monitor).

Wraps River's ADWIN (Adaptive Windowing, Bifet & Gavalda 2007), the standard online
change/concept-drift detector. ADWIN keeps a variable-length window of the recent stream
and automatically shrinks it when the mean changes, so it adapts to drift faster than a
fixed EWMA without a tuned forgetting factor. Here we use its adaptive window mean and
variance as the baseline for a z-style score, and also expose ADWIN's native
change-detection flag.

River is the same optional dependency the HST detector already needs; the import is lazy.
"""
import math
import pickle


class AdwinDetector:
    """
    delta   ADWIN confidence (smaller = more conservative, fewer window cuts).
    threshold  z above which a value is flagged.
    warmup  observations before scoring is trusted.
    """

    def __init__(self, delta: float = 0.002, threshold: float = 3.0, warmup: int = 20):
        self.delta = delta
        self.threshold = threshold
        self.warmup = warmup
        self._adwin = None
        self._n = 0
        self._last_drift = False

    def _ensure(self):
        if self._adwin is None:
            from river import drift
            self._adwin = drift.ADWIN(delta=self.delta)
        return self._adwin

    def score(self, value: float) -> float:
        """z of `value` against ADWIN's current adaptive-window mean/variance."""
        if self._n < self.warmup or self._adwin is None:
            return 0.0
        mean = float(getattr(self._adwin, "estimation", 0.0))
        var = float(getattr(self._adwin, "variance", 0.0))
        std = math.sqrt(var) if var > 0 else 0.0
        if std <= 1e-9:
            return 0.0
        return abs(value - mean) / std

    def is_anomaly(self, value: float) -> bool:
        # flag a large deviation OR an ADWIN-detected change at the previous step
        return self.score(value) >= self.threshold or self._last_drift

    def update(self, value: float) -> None:
        adwin = self._ensure()
        adwin.update(value)
        self._last_drift = bool(getattr(adwin, "drift_detected", False))
        self._n += 1

    def reset(self) -> None:
        self._adwin = None
        self._n = 0
        self._last_drift = False

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "AdwinDetector":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"AdwinDetector(delta={self.delta}, thr={self.threshold}, n={self._n})"
