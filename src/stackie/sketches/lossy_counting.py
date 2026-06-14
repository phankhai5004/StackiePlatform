"""Lossy Counting algorithm (Manku & Motwani 2002)."""
import pickle
from typing import List, Tuple


class LossyCounting:
    """
    Stream divided into buckets of width B = floor(1/ε).
    Each entry: (key, count, Δ) where Δ = bucket_id - 1 at insertion.
    At bucket boundary: prune entries where count + Δ ≤ current_bucket_id.

    Any item with true frequency f > ε·N guaranteed to survive pruning.
    Reported count satisfies  f - ε·N ≤ f̂ ≤ f.
    Memory: O((1/ε) · log(ε·N)) entries.

    Note: merge is approximate (no clean theoretical guarantee for merged summaries).
    """

    def __init__(self, epsilon: float = 0.01):
        self.epsilon = epsilon
        self.bucket_size = max(1, int(1.0 / epsilon))
        self._n: int = 0
        self._entries: dict = {}   # key -> (count, delta)

    def update(self, key: str) -> None:
        self._n += 1
        b_current = (self._n - 1) // self.bucket_size + 1
        if key in self._entries:
            count, delta = self._entries[key]
            self._entries[key] = (count + 1, delta)
        else:
            self._entries[key] = (1, b_current - 1)

        if self._n % self.bucket_size == 0:
            b_now = self._n // self.bucket_size
            self._entries = {
                k: v for k, v in self._entries.items() if v[0] + v[1] > b_now
            }

    def topk(self, k: int) -> List[Tuple[str, int]]:
        # Tie-break by key asc so rank order is deterministic regardless of
        # arrival/insertion order (needed for reproducible accuracy).
        return sorted(
            ((key, v[0]) for key, v in self._entries.items()),
            key=lambda x: (-x[1], x[0]),
        )[:k]

    def estimate(self, key: str) -> int:
        return self._entries.get(key, (0, 0))[0]

    def merge(self, other: "LossyCounting") -> "LossyCounting":
        result = LossyCounting(self.epsilon)
        result._n = self._n + other._n
        merged: dict = {}
        for k, (c, d) in self._entries.items():
            merged[k] = (merged.get(k, (0, 0))[0] + c, d)
        for k, (c, d) in other._entries.items():
            prev_c, prev_d = merged.get(k, (0, 0))
            merged[k] = (prev_c + c, min(prev_d, d) if prev_d else d)
        result._entries = merged
        return result

    def reset(self) -> None:
        self._n = 0
        self._entries.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "LossyCounting":
        return pickle.loads(data)

    def __len__(self) -> int:
        return len(self._entries)

    def __repr__(self) -> str:
        return f"LossyCounting(ε={self.epsilon}, B={self.bucket_size}, n={self._n}, entries={len(self._entries)})"
