"""Count-Min Sketch + min-heap for top-K (Cormode & Muthukrishnan 2005)."""
import math
import pickle
from typing import List, Tuple

import numpy as np


def _fnv_hash(key: str, seed: int, w: int) -> int:
    """Deterministic FNV-1a variant seeded for independent hash rows."""
    h = (2166136261 ^ (seed & 0xFFFF)) & 0xFFFFFFFF
    for c in key.encode("utf-8"):
        h ^= c
        h = (h * 16777619) & 0xFFFFFFFF
    return h % w


class CountMinSketch:
    """
    w × d integer matrix with min-heap tracking top-K estimated items.

    w = ceil(e / ε),  d = ceil(ln(1/δ)).
    For ε=0.001, δ=0.01 → w=2719, d=5 ≈ 54 KB.

    Point query overestimates only (no false negatives for heavy hitters).
    Merge: element-wise table addition.
    """

    def __init__(self, epsilon: float = 0.001, delta: float = 0.01, k: int = 10):
        self.epsilon = epsilon
        self.delta = delta
        self.k = k
        self.w = math.ceil(math.e / epsilon)
        self.d = math.ceil(math.log(1.0 / delta))
        self.table = np.zeros((self.d, self.w), dtype=np.int64)
        self._seeds = list(range(1, self.d + 1))
        # Lazy top-K: track all seen keys with last-known estimate
        self._candidates: dict = {}

    def update(self, key: str, count: int = 1) -> None:
        est = int(2**62)
        for i in range(self.d):
            j = _fnv_hash(key, self._seeds[i], self.w)
            self.table[i, j] += count
            if self.table[i, j] < est:
                est = int(self.table[i, j])
        self._candidates[key] = est

    def query(self, key: str) -> int:
        return min(int(self.table[i, _fnv_hash(key, self._seeds[i], self.w)])
                   for i in range(self.d))

    def topk(self, k: int) -> List[Tuple[str, int]]:
        # Refresh estimates for candidates then sort
        refreshed = {key: self.query(key) for key in self._candidates}
        # Tie-break by key asc so rank order is deterministic regardless of
        # arrival/insertion order (needed for reproducible accuracy).
        return sorted(refreshed.items(), key=lambda x: (-x[1], x[0]))[:k]

    def merge(self, other: "CountMinSketch") -> "CountMinSketch":
        if self.w != other.w or self.d != other.d:
            raise ValueError("Cannot merge CMS with different dimensions")
        result = CountMinSketch(self.epsilon, self.delta, self.k)
        result.table = self.table + other.table
        for k2, _ in other._candidates.items():
            result._candidates[k2] = 0  # will be refreshed on topk()
        for k2, _ in self._candidates.items():
            result._candidates[k2] = 0
        return result

    def reset(self) -> None:
        self.table[:] = 0
        self._candidates.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "CountMinSketch":
        return pickle.loads(data)

    def __repr__(self) -> str:
        return (f"CountMinSketch(ε={self.epsilon}, δ={self.delta}, "
                f"w={self.w}, d={self.d}, candidates={len(self._candidates)})")
