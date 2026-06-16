"""Online per-cell speed-anomaly detectors.

Mirrors `stackie.sketches`: a `make_detector(algo, **kw)` factory returning a fresh
detector. Every detector exposes the same online interface:
    update(value)      fold one observation into state
    score(value)       current anomaly score for `value` (no state change)
    is_anomaly(value)  threshold the score -> bool

A detector instance is held per H3 cell by the streaming jobs. Detector algos are the
sweep dimension for the anomaly axis, exactly as the five sketches were for top-K.
"""
from .ewma_z import EwmaZ
from .welford_z import WelfordZ
from .hst import HSTDetector
from .page_hinkley import PageHinkley


def make_detector(algo: str, **kw):
    """Factory: return a fresh detector for the given algorithm name.

    Unknown keyword args are passed through to the detector constructor so the
    harness can sweep thresholds / window sizes per algo.
    """
    if algo == "ewma_z":
        return EwmaZ(**kw)
    elif algo == "welford_z":
        return WelfordZ(**kw)
    elif algo == "hst":
        return HSTDetector(**kw)
    elif algo == "pagehinkley":
        return PageHinkley(**kw)
    else:
        raise ValueError(
            f"Unknown detector '{algo}'. "
            "Choose: ewma_z | welford_z | hst | pagehinkley"
        )


__all__ = [
    "EwmaZ", "WelfordZ", "HSTDetector", "PageHinkley", "make_detector",
]
