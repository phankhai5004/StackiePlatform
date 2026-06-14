"""Space-Saving heavy-hitter sketch (Metwally, Agrawal, El Abbadi 2005)."""
import pickle
from typing import List, Tuple


class SpaceSaving:
    """
    Maintains at most `capacity` (key, count, error) entries.

    Guarantee: any item with true frequency f > N/capacity is always in the summary.
    Error bound: for any reported item, 0 ≤ f̂ - f ≤ ε·N  where ε = 1/capacity.
    Update: O(capacity) worst case (finding min). Use sorted structure for O(log capacity).
    Merge: approx — add counts from both summaries, keep top capacity by count.
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        self._counts: dict = {}   # key -> estimated_count
        self._errors: dict = {}   # key -> max_error (count of evicted predecessor)

    def update(self, key: str, count: int = 1) -> None:
        if key in self._counts:
            self._counts[key] += count
        elif len(self._counts) < self.capacity:
            self._counts[key] = count
            self._errors[key] = 0
        else:
            min_key = min(self._counts, key=self._counts.__getitem__)
            min_count = self._counts.pop(min_key)
            self._errors.pop(min_key)
            self._counts[key] = min_count + count
            self._errors[key] = min_count

    def topk(self, k: int) -> List[Tuple[str, int]]:
        # Tie-break by key asc so rank order is deterministic regardless of
        # arrival/insertion order (needed for reproducible accuracy).
        return sorted(self._counts.items(), key=lambda x: (-x[1], x[0]))[:k]

    def estimate(self, key: str) -> int:
        return self._counts.get(key, 0)

    def error_bound(self, key: str) -> int:
        return self._errors.get(key, 0)

    def merge(self, other: "SpaceSaving") -> "SpaceSaving":
        merged: dict = {}
        for k, c in self._counts.items():
            merged[k] = merged.get(k, 0) + c
        for k, c in other._counts.items():
            merged[k] = merged.get(k, 0) + c
        result = SpaceSaving(self.capacity)
        for k, c in sorted(merged.items(), key=lambda x: (-x[1], x[0]))[: self.capacity]:
            result._counts[k] = c
            result._errors[k] = 0
        return result

    def reset(self) -> None:
        self._counts.clear()
        self._errors.clear()

    def to_bytes(self) -> bytes:
        return pickle.dumps(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> "SpaceSaving":
        return pickle.loads(data)

    def __len__(self) -> int:
        return len(self._counts)

    def __repr__(self) -> str:
        return f"SpaceSaving(cap={self.capacity}, entries={len(self._counts)})"
