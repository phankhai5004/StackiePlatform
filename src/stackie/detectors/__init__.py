"""Online per-cell speed-anomaly detectors.

Mirrors `stackie.sketches`: a `make_detector(algo, **kw)` factory returning a fresh
detector. Every detector exposes the same online interface:
    update(value)      fold one observation into state
    score(value)       current anomaly score for `value` (no state change)
    is_anomaly(value)  threshold the score -> bool

A detector instance is held per H3 cell by the streaming jobs. Detector algos are the
sweep dimension for the anomaly axis. The eight detectors span the streaming-anomaly
families: moving-statistic z-scores (ewma_z, welford_z), a learned isolation model (hst),
change-point / drift tests (pagehinkley, adwin), a forecasting residual (holt_winters), a
robust sliding-window quantile (quantile), and a histogram-density estimator (loda).
"""
from .ewma_z import EwmaZ
from .welford_z import WelfordZ
from .hst import HSTDetector
from .page_hinkley import PageHinkley
from .adwin import AdwinDetector
from .holt_winters import HoltWinters
from .quantile import QuantileDetector
from .loda import Loda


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
    elif algo == "adwin":
        return AdwinDetector(**kw)
    elif algo == "holt_winters":
        return HoltWinters(**kw)
    elif algo == "quantile":
        return QuantileDetector(**kw)
    elif algo == "loda":
        return Loda(**kw)
    else:
        raise ValueError(
            f"Unknown detector '{algo}'. Choose: ewma_z | welford_z | hst | "
            "pagehinkley | adwin | holt_winters | quantile | loda"
        )


__all__ = [
    "EwmaZ", "WelfordZ", "HSTDetector", "PageHinkley",
    "AdwinDetector", "HoltWinters", "QuantileDetector", "Loda",
    "make_detector",
]
