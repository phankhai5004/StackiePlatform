"""Exact counter — ground truth for accuracy evaluation."""
import pickle
from typing import List, Tuple


class Exact:
    """
    Exact frequency counter using a dict. O(N_distinct_keys) memory.
    Used as the oracle baseline and for the 'exact' engine comparison.
    """

    def __init__(self, capacity: int = 0):  # capacity ignored
        self._counts: dict = {}

    def update(self, key: str, count: int = 1) -> None:
        self._counts[key] = self._counts.get(key, 0) + count

    def topk(self, k: int) -> List[Tuple[str, int]]:
        # Tie-break by key asc so rank order is deterministic regardless of
        # arrival/insertion order (needed for reproducible accuracy).
        return sorted(self._counts.items(), key=lambda x: (-x[1], x[0]))[:k]

    def estimate(self, key: str) -> int:
        return self._counts.get(key, 0)

    def merge(self, other: "Exact") -> "Exact":
        result = Exact()
        for k, c in self._counts.items():
            result._counts[k] = result._counts.get(k, 0) + c
        for k, c in other._counts.items():
            result._counts[k] = result._counts.get(k, 0) + c
        return result

    def reset(self) -> None:
        self._counts.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "Exact":
        return pickle.loads(data)

    def __len__(self) -> int:
        return len(self._counts)

    def __repr__(self) -> str:
        return f"Exact(entries={len(self._counts)})"
