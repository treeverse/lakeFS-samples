"""Feature extraction from pre-cutoff telemetry only.

The extractor takes the pre-cutoff CSV and nothing else: no episode ID, no
label, no operator events, no clip. It refuses input that could leak the
outcome: samples at or after the cutoff, or columns that only exist after the
fact (such as the control mode).
"""

from __future__ import annotations

import csv
import io

from .fixture import CUTOFF_S, HZ, OBSTACLE_RANGE_M, PRE_CUTOFF_COLUMNS, STALL_SPEED_MPS

MIN_OBSERVATION_S = 6.0
FORBIDDEN_COLUMNS = {"mode", "label", "operator", "event_id", "episode_id", "assisted", "takeover"}


class LeakageError(ValueError):
    """Input contains information from at or after the decision time."""


class TelemetryError(ValueError):
    """Input is not usable telemetry."""


def extract_features(pre_cutoff_csv: bytes | str, cutoff_s: float = CUTOFF_S) -> dict:
    text = pre_cutoff_csv.decode() if isinstance(pre_cutoff_csv, bytes) else pre_cutoff_csv
    reader = csv.DictReader(io.StringIO(text))
    columns = set(reader.fieldnames or [])
    leaked = columns & FORBIDDEN_COLUMNS
    if leaked:
        raise LeakageError(f"pre-cutoff input contains outcome columns: {sorted(leaked)}")
    missing = set(PRE_CUTOFF_COLUMNS) - columns
    if missing:
        raise TelemetryError(f"telemetry is missing columns: {sorted(missing)}")

    rows = list(reader)
    if not rows:
        raise TelemetryError("telemetry is empty")
    times = [float(r["t_s"]) for r in rows]
    if max(times) >= cutoff_s:
        raise LeakageError(f"telemetry includes samples at or after the cutoff ({max(times)} s >= {cutoff_s} s)")
    step = 1 / HZ
    for a, b in zip(times, times[1:]):
        if not 0 < b - a < step * 1.5:
            raise TelemetryError(f"telemetry gap or disorder between {a} s and {b} s")
    observed = times[-1] + step - times[0]
    if observed < MIN_OBSERVATION_S - 1e-9:
        raise TelemetryError(f"only {observed:.1f} s observed, need at least {MIN_OBSERVATION_S} s")

    stalled = []
    for r in reversed(rows):
        if float(r["speed_mps"]) >= STALL_SPEED_MPS:
            break
        stalled.append(r)
    stall_seconds = round(len(stalled) * step, 1)
    obstructed = any(float(r["obstacle_m"]) < OBSTACLE_RANGE_M for r in stalled)
    return {"stall_seconds": stall_seconds, "obstructed": obstructed}
