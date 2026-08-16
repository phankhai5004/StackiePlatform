from .space_saving import SpaceSaving
from .misra_gries import MisraGries
from .count_min import CountMinSketch
from .lossy_counting import LossyCounting
from .exact import Exact


def make_sketch(algo: str, k: int = 10, epsilon: float = 0.01):
    """Factory: returns a fresh sketch for the given algorithm name."""
    capacity = max(1, int(k / epsilon))
    if algo == "ss":
        return SpaceSaving(capacity)
    elif algo == "mg":
        return MisraGries(capacity)
    elif algo == "cms":
        return CountMinSketch(epsilon=epsilon, delta=0.01, k=k)
    elif algo == "lc":
        return LossyCounting(epsilon=epsilon)
    elif algo == "exact":
        return Exact()
    else:
        raise ValueError(f"Unknown algo '{algo}'. Choose: ss | mg | cms | lc | exact")


__all__ = [
    "SpaceSaving", "MisraGries", "CountMinSketch", "LossyCounting", "Exact",
    "make_sketch",
]
