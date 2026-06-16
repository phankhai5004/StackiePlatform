"""Page-Hinkley change-point detector (per-cell online speed monitor).

Detects a sustained shift in the mean of the speed series rather than per-point
outliers, the drift-flavored angle. Hand-rolled (mirrors the self-contained sketch
style) so it carries no extra dependency. Two-sided: tracks the cumulative deviation
in both directions so a congestion drop (mean speed falling) is caught as well as an
incident spike (mean speed rising). A change point fires when either statistic
exceeds lambda.

Reference: Page (1954), as used in streaming drift detection (e.g. River's
drift.PageHinkley).
"""
import pickle


class PageHinkley:
    """
    delta   per-step slack in value units (km/h); absorbs baseline noise so a
            stationary series does not latch. Must be below the real shift size.
    lam     detection threshold (lambda); larger = fewer, more confident alerts.
    warmup  observations before scoring is trusted.

    The baseline mean is a true incremental average (mean_t = mean_{t-1} +
    (x - mean_{t-1})/t) so deviations are zero-centred on a stationary cell; an
    EWMA-frozen mean would let noise random-walk past lambda and false-fire.
    """

    def __init__(self, delta: float = 1.0, lam: float = 30.0, warmup: int = 20):
        self.delta = delta
        self.lam = lam
        self.warmup = warmup
        self._n = 0
        self._mean = 0.0
        # upward-shift accumulator (cum_up - running min)
        self._cum_up = 0.0
        self._min_up = 0.0
        # downward-shift accumulator (cum_dn - running min)
        self._cum_dn = 0.0
        self._min_dn = 0.0

    def score(self, value: float) -> float:
        """Two-sided test statistic: max of the up/down Page-Hinkley sums."""
        if self._n < self.warmup:
            return 0.0
        return max(self._cum_up - self._min_up, self._cum_dn - self._min_dn)

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.lam

    def update(self, value: float) -> None:
        self._n += 1
        # true incremental average
        self._mean += (value - self._mean) / self._n
        # upward: accumulate value above mean + slack
        self._cum_up += value - self._mean - self.delta
        self._min_up = min(self._min_up, self._cum_up)
        # downward: accumulate value below mean + slack
        self._cum_dn += self._mean - value - self.delta
        self._min_dn = min(self._min_dn, self._cum_dn)

    def reset(self) -> None:
        self._n = 0
        self._mean = 0.0
        self._cum_up = self._min_up = 0.0
        self._cum_dn = self._min_dn = 0.0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "PageHinkley":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"PageHinkley(lam={self.lam}, n={self._n})"
