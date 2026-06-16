"""Half-Space Trees anomaly detector (River) — the recognized online-ML algorithm.

Wraps river.anomaly.HalfSpaceTrees (Tan, Ting & Liu 2011), a streaming isolation
ensemble. Unlike the hand-rolled z-score detectors this is a learned model with a
real training step, giving the thesis a published online-learning baseline to compare
against. Univariate here (one feature: speed); River scores in [0, 1], higher = more
anomalous, so we threshold on the raw score.

River is an optional dependency; import is lazy so the package loads even where River
is not installed (the z-score detectors still work).
"""
import pickle


class HSTDetector:
    """
    River HalfSpaceTrees over a single 'speed' feature.

    speed_max  upper limit of the feature range (HST needs bounded features;
               HCMC bus speeds rarely exceed ~120 km/h).
    threshold  anomaly score in [0,1] above which a value is flagged.
    warmup     observations before scoring is trusted.
    """

    def __init__(self, n_trees: int = 10, height: int = 8, window_size: int = 50,
                 speed_max: float = 120.0, threshold: float = 0.8, warmup: int = 20,
                 seed: int = 42):
        self.n_trees = n_trees
        self.height = height
        self.window_size = window_size
        self.speed_max = speed_max
        self.threshold = threshold
        self.warmup = warmup
        self.seed = seed
        self._n = 0
        self._model = None  # lazily built (River import deferred)

    def _ensure_model(self):
        if self._model is None:
            from river import anomaly
            self._model = anomaly.HalfSpaceTrees(
                n_trees=self.n_trees,
                height=self.height,
                window_size=self.window_size,
                limits={"speed": (0.0, self.speed_max)},
                seed=self.seed,
            )
        return self._model

    def score(self, value: float) -> float:
        if self._n < self.warmup or self._model is None:
            return 0.0
        return float(self._model.score_one({"speed": float(value)}))

    def is_anomaly(self, value: float) -> bool:
        return self.score(value) >= self.threshold

    def update(self, value: float) -> None:
        model = self._ensure_model()
        model.learn_one({"speed": float(value)})
        self._n += 1

    def reset(self) -> None:
        self._model = None
        self._n = 0

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "HSTDetector":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return f"HSTDetector(trees={self.n_trees}, thr={self.threshold}, n={self._n})"
