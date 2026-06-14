"""Misra-Gries heavy-hitter sketch (Misra & Gries 1982)."""
import pickle
from typing import List, Tuple


class MisraGries:
    """
    Maintains at most `capacity` counters.

    Guarantee: any item with true frequency f > N/capacity appears in summary.
    Error bound: reported count f̂ satisfies  f - N/capacity ≤ f̂ ≤ f  (underestimate).
    Update: O(capacity) worst case when evicting (dict rebuild).
    Merge: approx — sum matching counters, keep top capacity.
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        self._counters: dict = {}

    def update(self, key: str) -> None:
        """Process one event (count=1)."""
        if key in self._counters:
            self._counters[key] += 1
        elif len(self._counters) < self.capacity:
            self._counters[key] = 1
        else:
            # Decrement all by 1; remove zeros.
            new = {k: v - 1 for k, v in self._counters.items() if v > 1}
            if len(new) < self.capacity:
                new[key] = 1
            self._counters = new

    def topk(self, k: int) -> List[Tuple[str, int]]:
        # Tie-break by key asc so rank order is deterministic regardless of
        # arrival/insertion order (needed for reproducible accuracy).
        return sorted(self._counters.items(), key=lambda x: (-x[1], x[0]))[:k]

    def estimate(self, key: str) -> int:
        return self._counters.get(key, 0)

    def merge(self, other: "MisraGries") -> "MisraGries":
        merged: dict = {}
        for k, c in self._counters.items():
            merged[k] = merged.get(k, 0) + c
        for k, c in other._counters.items():
            merged[k] = merged.get(k, 0) + c
        result = MisraGries(self.capacity)
        for k, c in sorted(merged.items(), key=lambda x: (-x[1], x[0]))[: self.capacity]:
            result._counters[k] = c
        return result

    def reset(self) -> None:
        self._counters.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "MisraGries":
        return pickle.loads(data)

    def __len__(self) -> int:
        return len(self._counters)

    def __repr__(self) -> str:
        return f"MisraGries(cap={self.capacity}, entries={len(self._counters)})"
