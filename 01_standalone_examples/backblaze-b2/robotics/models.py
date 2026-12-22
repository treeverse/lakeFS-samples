"""The two deterministic predictors.

A: predicts assisted when the stall lasted at least one learned threshold.
B: learns a separate threshold for clear and obstructed stalls.

Both are fitted by minimising classification errors over integer thresholds
1..7, breaking ties toward the smaller threshold.
"""

from __future__ import annotations

from .util import canonical_json, sha256_hex

THRESHOLDS = range(1, 8)
MODELS = ("A", "B")
DESCRIPTIONS = {"A": "stall time only", "B": "stall time and obstruction"}


def fit_threshold(samples: list[tuple[float, bool]]) -> int:
    if not samples:
        raise ValueError("cannot fit a threshold on no samples")
    best, best_errors = None, None
    for t in THRESHOLDS:
        errors = sum((duration >= t) != target for duration, target in samples)
        if best_errors is None or errors < best_errors:
            best, best_errors = t, errors
    return best


def fit(model: str, training: list[dict]) -> dict:
    """training rows: {"stall_seconds", "obstructed", "assisted"}."""
    if model == "A":
        return {"model": "A", "threshold": fit_threshold(
            [(r["stall_seconds"], r["assisted"]) for r in training])}
    if model == "B":
        clear = [(r["stall_seconds"], r["assisted"]) for r in training if not r["obstructed"]]
        blocked = [(r["stall_seconds"], r["assisted"]) for r in training if r["obstructed"]]
        return {"model": "B", "threshold_clear": fit_threshold(clear),
                "threshold_obstructed": fit_threshold(blocked)}
    raise ValueError(f"unknown model {model!r}")


def predict(params: dict, features: dict) -> bool:
    if params["model"] == "A":
        return features["stall_seconds"] >= params["threshold"]
    if params["model"] == "B":
        t = params["threshold_obstructed"] if features["obstructed"] else params["threshold_clear"]
        return features["stall_seconds"] >= t
    raise ValueError(f"unknown model {params.get('model')!r}")


def model_hash(params: dict) -> str:
    return sha256_hex(canonical_json(params))
