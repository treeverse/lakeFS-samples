"""Deterministic, explicitly synthetic warehouse-robot fleet data.

Everything here is generated from a fixed seed, so two runs on any machine
produce byte-identical files with identical SHA-256 hashes.

The task: at a fixed decision time (the *cutoff*), a robot has been stalled for
some seconds. Will an operator have to take over before it delivers? Model
inputs come only from telemetry recorded before the cutoff. Operator events,
the full recording, the clip and the label are written to separate objects and
are never read by feature extraction.
"""

from __future__ import annotations

import csv
import io
import json
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .gif import write_gif
from .util import canonical_json, sha256_hex

SEED = 20261102
FIXTURE_VERSION = "robotics-fixture-v1"
CUTOFF_S = 8.0           # decision time, seconds after the episode starts
HZ = 10                  # telemetry sample rate
EPISODE_S = 20.0         # full recording length
STALL_SPEED_MPS = 0.05   # below this the robot counts as stalled
OBSTACLE_RANGE_M = 0.6   # an obstacle closer than this blocks the path
SENSOR_MAX_M = 5.0
AISLE_LENGTH_M = 20.0
GIF_FPS = 2
BASE_TIME = datetime(2026, 11, 2, 6, 0, 0, tzinfo=timezone.utc)

AUTONOMOUS = "autonomous"
ASSISTED = "assisted"

PRE_CUTOFF_COLUMNS = ["ts_ms", "t_s", "x_m", "y_m", "speed_mps", "obstacle_m", "battery_pct"]
FULL_COLUMNS = PRE_CUTOFF_COLUMNS + ["mode"]

# The four evaluation episodes the story is about.
SPECIAL_EVAL = {
    "E006": (5, False, AUTONOMOUS, AUTONOMOUS),
    "E009": (3, True, ASSISTED, ASSISTED),
    "E014": (1, True, ASSISTED, ASSISTED),
    "E017": (5, True, AUTONOMOUS, ASSISTED),
}
# (stall seconds, obstructed, assisted) for the other sixteen, used twice in order.
ORDINARY_EVAL = [
    (1, 0, 0), (1, 1, 0), (2, 0, 0), (3, 0, 0),
    (4, 0, 1), (5, 1, 1), (6, 1, 1), (6, 0, 1),
]
FEATURED = "E017"
CONTRAST = "E009"
EXCLUDED = {"E021": "telemetry gap from 3.2 s to 4.6 s; failed capture QA, excluded from evaluation"}

FEATURE_DEFINITION = {
    "version": "features-v1",
    "cutoff_s": CUTOFF_S,
    "sample_rate_hz": HZ,
    "min_observation_s": 6.0,
    "inputs": "episodes/<id>/pre_cutoff.csv only",
    "forbidden_inputs": ["mode", "operator events", "full telemetry", "clip", "label", "episode id"],
    "features": {
        "stall_seconds": f"length of the final run of samples with speed_mps < {STALL_SPEED_MPS} "
                         f"that ends at the cutoff, in seconds",
        "obstructed": f"true if obstacle_m < {OBSTACLE_RANGE_M} at any sample in that run",
    },
    "target": "assisted if an operator takes over between the cutoff and delivery",
}


@dataclass(frozen=True)
class EpisodeSpec:
    episode_id: str
    split: str                 # train | eval | excluded
    stall_s: int
    obstructed: bool
    assisted: bool             # what the operator log says actually happened
    label_v1: str              # label as first published
    label_v2: str              # label after review (differs only for E017)
    index: int


def training_specs() -> list[EpisodeSpec]:
    specs = []
    n = 0
    for stall in range(1, 7):
        for obstructed in (False, False, False, True):
            n += 1
            assisted = stall >= (2 if obstructed else 4)
            label = ASSISTED if assisted else AUTONOMOUS
            specs.append(EpisodeSpec(f"T{n:03d}", "train", stall, obstructed, assisted, label, label, n))
    return specs


def evaluation_specs() -> list[EpisodeSpec]:
    specs = []
    ordinary = iter(ORDINARY_EVAL * 2)
    for n in range(1, 21):
        eid = f"E{n:03d}"
        if eid in SPECIAL_EVAL:
            stall, obstructed, v1, v2 = SPECIAL_EVAL[eid]
            assisted = v2 == ASSISTED
        else:
            stall, obs, a = next(ordinary)
            obstructed, assisted = bool(obs), bool(a)
            v1 = v2 = ASSISTED if assisted else AUTONOMOUS
        specs.append(EpisodeSpec(eid, "eval", stall, obstructed, assisted, v1, v2, 100 + n))
    return specs


def excluded_specs() -> list[EpisodeSpec]:
    return [EpisodeSpec("E021", "excluded", 2, False, False, AUTONOMOUS, AUTONOMOUS, 121)]


def all_specs() -> list[EpisodeSpec]:
    return training_specs() + evaluation_specs() + excluded_specs()


# --------------------------------------------------------------------------- #
# Episode simulation. One function gives the robot's state at any time, and
# both the telemetry and the clip are sampled from it, so they stay in sync.
# --------------------------------------------------------------------------- #

@dataclass
class Episode:
    spec: EpisodeSpec
    start: datetime
    approach_speed: float
    stall_start: float
    x_stall: float
    x_obstacle: float | None
    resolve_t: float           # operator takeover, or the robot resuming on its own
    arrive_t: float
    battery0: float
    swerve: bool
    jitter_seed: int
    events: list = field(default_factory=list)


def build_episode(spec: EpisodeSpec) -> Episode:
    rng = random.Random(f"{SEED}:{spec.episode_id}")
    start = BASE_TIME + timedelta(minutes=41 * spec.index, seconds=rng.randint(0, 59),
                                  milliseconds=rng.randint(0, 999))
    approach = round(0.9 + 0.3 * rng.random(), 3)
    stall_start = round(CUTOFF_S - spec.stall_s, 1)
    x_stall = round(approach * stall_start, 3)
    x_obstacle = round(x_stall + 0.35 + 0.1 * rng.random(), 3) if spec.obstructed else None
    resolve_t = round(CUTOFF_S + 1.0 + 0.1 * rng.randint(0, 20), 1)
    arrive_t = round(17.5 + 0.1 * rng.randint(0, 10), 1)
    ep = Episode(spec, start, approach, stall_start, x_stall, x_obstacle, resolve_t, arrive_t,
                 battery0=round(80 + 15 * rng.random(), 1), swerve=spec.assisted and spec.obstructed,
                 jitter_seed=rng.randint(0, 10**6))
    if spec.assisted:
        ts = lambda t: (start + timedelta(seconds=t)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        op = f"op-{rng.randint(1, 12):02d}"
        day = start.strftime("%Y%m%d")
        ep.events = [
            {"event_id": f"OPS-{day}-{spec.episode_id}-01", "type": "takeover", "t_s": resolve_t,
             "ts": ts(resolve_t), "operator": op,
             "reason": "pallet blocked by an obstacle in the aisle" if spec.obstructed
                       else "robot did not resume after a stall"},
            {"event_id": f"OPS-{day}-{spec.episode_id}-02", "type": "release", "t_s": arrive_t,
             "ts": ts(arrive_t), "operator": op, "reason": "delivery completed under teleoperation"},
        ]
    return ep


def state_at(ep: Episode, t: float) -> dict:
    """Robot state at time t (seconds after the episode starts)."""
    if t < ep.stall_start:
        x, speed = ep.approach_speed * t, ep.approach_speed
    elif t < ep.resolve_t:
        x, speed = ep.x_stall, 0.0
    elif t < ep.arrive_t:
        v = (AISLE_LENGTH_M - ep.x_stall) / (ep.arrive_t - ep.resolve_t)
        x, speed = ep.x_stall + v * (t - ep.resolve_t), v
    else:
        x, speed = AISLE_LENGTH_M, 0.0

    y = 0.0
    if ep.swerve and ep.resolve_t <= t < ep.arrive_t and ep.x_obstacle is not None:
        # The operator steers around the obstacle; the clip shows the path, not who drove it.
        d = abs(x - ep.x_obstacle)
        y = round(max(0.0, 0.9 - 0.45 * d), 3)

    obstacle_present = ep.x_obstacle is not None and (ep.spec.assisted or t < ep.resolve_t - 0.3)
    if obstacle_present and ep.x_obstacle >= x:
        obstacle_m = min(SENSOR_MAX_M, ep.x_obstacle - x)
    else:
        obstacle_m = SENSOR_MAX_M
    mode = "teleop" if ep.spec.assisted and ep.resolve_t <= t < ep.arrive_t else "auto"
    return {"x": x, "y": y, "speed": speed, "obstacle_m": obstacle_m,
            "obstacle_present": obstacle_present, "mode": mode}


def _telemetry_rows(ep: Episode, until: float) -> list[dict]:
    rng = random.Random(ep.jitter_seed)
    rows = []
    start_ms = int(ep.start.timestamp() * 1000)
    n = int(round(until * HZ))
    for i in range(n):
        t = round(i / HZ, 1)
        s = state_at(ep, t)
        speed = s["speed"] + (rng.random() * 0.02 - 0.01 if s["speed"] > 0 else rng.random() * 0.01)
        obstacle = s["obstacle_m"] if s["obstacle_m"] < SENSOR_MAX_M else SENSOR_MAX_M - rng.random() * 0.3
        rows.append({
            "ts_ms": start_ms + i * (1000 // HZ),
            "t_s": f"{t:.1f}",
            "x_m": f"{s['x']:.3f}",
            "y_m": f"{s['y']:.3f}",
            "speed_mps": f"{max(0.0, speed):.3f}",
            "obstacle_m": f"{obstacle:.3f}",
            "battery_pct": f"{ep.battery0 - 0.04 * t:.2f}",
            "mode": s["mode"],
        })
    return rows


def _csv(rows: list[dict], columns: list[str]) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def pre_cutoff_csv(ep: Episode) -> bytes:
    rows = _telemetry_rows(ep, CUTOFF_S)
    if ep.spec.episode_id in EXCLUDED:
        rows = [r for r in rows if not 3.2 <= float(r["t_s"]) < 4.6]
    return _csv(rows, PRE_CUTOFF_COLUMNS)


def full_telemetry_csv(ep: Episode) -> bytes:
    return _csv(_telemetry_rows(ep, EPISODE_S), FULL_COLUMNS)


# --------------------------------------------------------------------------- #
# The clip: an original, deliberately plain top-down warehouse scene.
# --------------------------------------------------------------------------- #

W, H = 128, 72
PALETTE = [
    (214, 211, 204),  # 0 floor
    (64, 70, 84),     # 1 racks
    (126, 146, 178),  # 2 pick-up dock
    (98, 176, 108),   # 3 delivery zone
    (243, 140, 36),   # 4 robot
    (150, 98, 48),    # 5 pallet
    (206, 52, 52),    # 6 obstacle
    (250, 250, 250),  # 7 time bar
    (241, 207, 42),   # 8 cutoff marker
    (34, 36, 42),     # 9 time bar background
    (178, 174, 166),  # 10 aisle markings
]
X0, X1 = 16, 110      # aisle x range in pixels
Y_CENTER = 34


def _px(x_m: float) -> int:
    return int(round(X0 + (X1 - X0) * x_m / AISLE_LENGTH_M))


def _frame(ep: Episode, t: float) -> bytes:
    img = bytearray(W * H)

    def rect(x0, y0, x1, y1, c):
        for yy in range(max(0, y0), min(H, y1)):
            row = yy * W
            for xx in range(max(0, x0), min(W, x1)):
                img[row + xx] = c

    rect(0, 0, W, 9, 1)
    rect(0, 56, W, 63, 1)
    for xx in range(4, W, 12):
        rect(xx, 9, xx + 6, 10, 10)
        rect(xx, 55, xx + 6, 56, 10)
    rect(1, 20, X0 - 2, 48, 2)
    rect(X1 + 6, 20, W - 1, 48, 3)

    s = state_at(ep, t)
    if s["obstacle_present"] and ep.x_obstacle is not None:
        ox = _px(ep.x_obstacle) + 7
        rect(ox, Y_CENTER - 8, ox + 6, Y_CENTER + 9, 6)
    rx = _px(s["x"])
    ry = Y_CENTER - int(round(s["y"] * 14))
    rect(rx - 6, ry - 6, rx + 7, ry + 7, 4)
    rect(rx - 3, ry - 3, rx + 4, ry + 4, 5)

    rect(0, 63, W, H, 9)
    rect(2, 66, 2 + int((W - 4) * t / EPISODE_S), 69, 7)
    cx = 2 + int((W - 4) * CUTOFF_S / EPISODE_S)
    rect(cx, 64, cx + 1, 71, 8)
    return bytes(img)


def clip_gif(ep: Episode) -> bytes:
    n = int(EPISODE_S * GIF_FPS)
    frames = [_frame(ep, i / GIF_FPS) for i in range(n)]
    return write_gif(W, H, PALETTE, frames, delay_cs=100 // GIF_FPS)


# --------------------------------------------------------------------------- #
# Assembling the capture: every file, keyed by its repository-relative path.
# --------------------------------------------------------------------------- #

def _json(obj) -> bytes:
    return (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode()


def label_record(ep: Episode, label: str) -> dict:
    return {
        "episode_id": ep.spec.episode_id,
        "label": label,
        "schema": "label-v1",
        "source": "clip review",
        "labeled_by": "annotator-a",
        "labeled_at": (ep.start + timedelta(days=2)).date().isoformat(),
    }


def build_capture() -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    episodes = {s.episode_id: build_episode(s) for s in all_specs()}
    for eid, ep in episodes.items():
        files[f"episodes/{eid}/pre_cutoff.csv"] = pre_cutoff_csv(ep)
        files[f"episodes/{eid}/telemetry.csv"] = full_telemetry_csv(ep)
        if ep.spec.split != "train":
            files[f"episodes/{eid}/frames.gif"] = clip_gif(ep)
        files[f"labels/{eid}.json"] = _json(label_record(ep, ep.spec.label_v1))
        files[f"private/operator-events/{eid}.json"] = _json({
            "episode_id": eid,
            "episode_start": ep.start.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "events": ep.events,
        })

    def split(name, specs, media):
        return {
            "split": name,
            "cutoff_s": CUTOFF_S,
            "feature_definition": "features/definition.json",
            "episodes": [
                {"episode_id": s.episode_id,
                 "inputs": f"episodes/{s.episode_id}/pre_cutoff.csv",
                 "label": f"labels/{s.episode_id}.json",
                 **({"media": f"episodes/{s.episode_id}/frames.gif"} if media else {})}
                for s in specs
            ],
        }

    files["splits/train.json"] = _json(split("train", training_specs(), media=False))
    files["splits/eval.json"] = _json(split("eval", evaluation_specs(), media=True))
    files["splits/excluded.json"] = _json({"excluded": [{"episode_id": k, "reason": v} for k, v in EXCLUDED.items()]})
    files["features/definition.json"] = _json(FEATURE_DEFINITION)
    files["manifests/sha256.json"] = _json({
        "fixture_version": FIXTURE_VERSION,
        "seed": SEED,
        "synthetic": True,
        "files": {p: sha256_hex(b) for p, b in sorted(files.items())},
    })
    return files


def fixture_digest(files: dict[str, bytes]) -> str:
    return sha256_hex(canonical_json({p: sha256_hex(b) for p, b in sorted(files.items())}))


def write_capture(directory: Path) -> dict[str, str]:
    """Write the capture to a local working directory. Returns path -> sha256."""
    files = build_capture()
    for rel, data in files.items():
        path = directory / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    return {rel: sha256_hex(data) for rel, data in files.items()}
