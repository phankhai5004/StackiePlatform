"""LODA-style lightweight online density anomaly detector (per-cell speed monitor).

LODA (Pevny 2016, "Loda: Lightweight on-line detector of anomalies") scores a point by
the average negative log-density of an ensemble of random one-dimensional projections,
each estimated by a histogram. Over a single feature (per-cell mean speed) the random
projections collapse to the feature itself, so LODA reduces to an online histogram density
estimator: standardise the value with a running mean/std, drop it into a fixed grid of
bins with exponentially decayed counts, and score it by how rare its bin is. A value in a
seldom-visited bin (a speed the cell almost never shows) gets a high score.

Bounded memory (a fixed number of bins) and O(1) update, consistent with the streaming
premise.
"""
import math
import pickle


class Loda:
    """
    n_bins   histogram resolution over the standardised range [-lim, lim].
    lim      standardised range covered by the grid (values clamped to it).
    decay    multiplicative decay applied to all bins each step (recency weighting).
    threshold  negative-log-density (nats) above which a value is flagged; ~3.5 nats
               corresponds to a bin probability around 3 percent.
    warmup   observations before scoring is trusted.
    """

    def __init__(self, n_bins: int = 40, lim: float = 5.0, decay: float = 0.999,
                 threshold: float = 4.5, warmup: int = 30):
        self.n_bins = n_bins
        self.lim = lim
        self.decay = decay
        self.threshold = threshold
        self.warmup = warmup
        self._bins = [0.0] * n_bins
        self._total = 0.0
        # running mean/std for standardisation (Welford)
        self._n = 0
        self._mean = 0.0
        self._m2 = 0.0

    def _std(self) -> float:
        if self._n < 2:
            return 1.0
        v = self._m2 / (self._n - 1)
        return math.sqrt(v) if v > 1e-12 else 1.0

    def _bin_index(self, value: float) -> int:
        z = (value - self._mean) / self._std()
        z = max(-self.lim, min(self.lim, z))
        frac = (z + self.lim) / (2 * self.lim)
        return min(self.n_bins - 1, max(0, int(frac * self.n_bins)))

    def score(self, value: float) -> float:
        """Negative log probability of the value's bin (high = rare = anomalous)."""
        if self._n < self.warmup or self._total <= 0:
            return 0.0
        i = self._bin_index(value)
        p = (self._bins[i] + 1.0) / (self._total + self.n_bins)   # Laplace-smoothed
        return -math.log(p)

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.threshold

    def update(self, value: float) -> None:
        # update standardiser
        self._n += 1
        delta = value - self._mean
        self._mean += delta / self._n
        self._m2 += delta * (value - self._mean)
        # decay then deposit into the bin
        if self.decay < 1.0:
            self._bins = [b * self.decay for b in self._bins]
            self._total *= self.decay
        i = self._bin_index(value)
        self._bins[i] += 1.0
        self._total += 1.0

    def reset(self) -> None:
        self._bins = [0.0] * self.n_bins
        self._total = 0.0
        self._n = 0
        self._mean = 0.0
        self._m2 = 0.0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "Loda":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"Loda(bins={self.n_bins}, thr={self.threshold}, n={self._n})"
