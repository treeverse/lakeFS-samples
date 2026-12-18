"""lakeFS Mount (Everest) helpers. Standard library only.

Works in two places:
  * on a macOS or Linux host, with an Everest binary you already have (NFS on macOS);
  * in the Jupyter container started with the opt-in mount profile (FUSE on Linux).

Mounts are read-only (Everest's default) and always go into empty directories
this module creates, so a folder of pre-downloaded files can never pass for a
mount. Credentials come from the environment and are passed to Everest through
its environment, never on the command line.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path

SAMPLE_ACCESS_KEY = "AKIAIOSFOLKFSSAMPLES"
SAMPLE_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"


class MountError(RuntimeError):
    pass


def settings(env=os.environ) -> dict:
    in_container = Path("/home/jovyan").exists() and platform.system() == "Linux"
    return {
        "endpoint": env.get("LAKEFS_MOUNT_ENDPOINT")
                    or ("http://lakefs:8000" if in_container else "http://127.0.0.1:8085"),
        "access_key": env.get("LAKEFS_ACCESS_KEY_ID", SAMPLE_ACCESS_KEY),
        "secret_key": env.get("LAKEFS_SECRET_ACCESS_KEY", SAMPLE_SECRET_KEY),
        "demo_id": env.get("ROBOTICS_DEMO_ID", "robotics-b2-demo"),
        "protocol": "nfs" if platform.system() == "Darwin" else "fuse",
        "everest": env.get("EVEREST_BINARY", "everest"),
        "base_dir": Path(env.get("ROBOTICS_MOUNT_DIR",
                                 str(Path.home() / ".cache" / "robotics-b2-demo" / "mounts"))),
    }


def everest_available(binary: str) -> str | None:
    path = shutil.which(binary) or (binary if Path(binary).is_file() else None)
    if not path:
        return None
    if platform.system() == "Linux" and not Path("/dev/fuse").exists():
        return None
    try:
        out = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=20)
        return out.stdout.strip() or out.stderr.strip()
    except (OSError, subprocess.TimeoutExpired):
        return None


def _api(s, path):
    req = urllib.request.Request(f"{s['endpoint']}/api/v1{path}")
    token = base64.b64encode(f"{s['access_key']}:{s['secret_key']}".encode()).decode()
    req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def resolve_tag(s, repo: str, tag: str) -> str:
    return _api(s, f"/repositories/{repo}/tags/{tag}")["commit_id"]


def _env(s):
    env = dict(os.environ)
    env.update(LAKECTL_SERVER_ENDPOINT_URL=s["endpoint"], LAKECTL_CREDENTIALS_ACCESS_KEY_ID=s["access_key"],
               LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY=s["secret_key"])
    return env


def is_mounted(directory: Path) -> bool:
    target = str(directory.resolve())
    try:
        out = subprocess.run(["mount"], capture_output=True, text=True, timeout=10).stdout
    except OSError:
        return False
    return any(f" on {target} " in line or line.split(" on ")[-1].startswith(target + " ")
               for line in out.splitlines())


def mount(s, uri: str, directory: Path, presign: bool = True) -> dict:
    """Mount `uri` read-only into a new, empty directory."""
    directory = Path(directory)
    if str(directory.resolve()).startswith("/home/jovyan/notebooks"):
        # A FUSE mount cannot sit on top of Docker Desktop's bind mount of the sample folder.
        raise MountError("mount folders must not be under /home/jovyan/notebooks (a Docker bind mount)")
    if is_mounted(directory):
        unmount(s, directory)
    if directory.exists() and any(directory.iterdir()):
        raise MountError(f"{directory} is not empty; refusing to mount over existing files")
    directory.mkdir(parents=True, exist_ok=True)
    cache = directory.parent / f".cache-{directory.name}"
    if cache.exists():
        shutil.rmtree(cache)
    log = directory.parent / f".{directory.name}.log"
    cmd = [s["everest"], "mount", uri, str(directory), "--protocol", s["protocol"],
           "--cache-dir", str(cache), "--cache-create-provided-dir",
           f"--presign={'true' if presign else 'false'}", "--log-level", "warn", "--log-output", str(log)]
    t0 = time.monotonic()
    proc = subprocess.run(cmd, env=_env(s), capture_output=True, text=True, timeout=120)
    elapsed = time.monotonic() - t0
    if proc.returncode != 0 or not is_mounted(directory):
        detail = (log.read_text()[-600:] if log.exists() else "") or proc.stderr[-600:] or proc.stdout[-600:]
        directory.rmdir() if directory.exists() and not any(directory.iterdir()) else None
        raise MountError(f"everest could not mount {uri}: {_last_error(detail)}")
    return {"uri": uri, "directory": str(directory), "cache_dir": str(cache), "presign": presign,
            "protocol": s["protocol"], "mount_seconds": round(elapsed, 2), "read_only": True}


def _last_error(text: str) -> str:
    for line in reversed(text.strip().splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
            if rec.get("level") in ("error", "fatal"):
                return rec.get("msg", line) + (f": {rec['error']}" if rec.get("error") else "")
        except ValueError:
            if "error" in line.lower() or "not found" in line.lower() or "could not" in line.lower():
                return line
    return text.strip().splitlines()[-1] if text.strip() else "unknown error"


def unmount(s, directory: Path) -> bool:
    directory = Path(directory)
    if is_mounted(directory):
        subprocess.run([s["everest"], "umount", str(directory)], env=_env(s), capture_output=True, timeout=60)
    if is_mounted(directory):
        raise MountError(f"{directory} is still mounted")
    return True


def dir_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in Path(path).rglob("*") if p.is_file()) if Path(path).exists() else 0


def targets(s, versions=("v1", "v2"), try_dataset: bool = True,
            presign: bool = True) -> tuple[list[tuple[str, str]], dict]:
    """Pick what to mount: Dataset versions if this Mount build accepts them, else the pinned source commits."""
    demo, base = s["demo_id"], s["base_dir"]
    base.mkdir(parents=True, exist_ok=True)
    result = {"supported": None, "error": "not tried"}
    if try_dataset:
        try:
            m = mount(s, f"lakefs://{demo}-eval/v1/", base / "dataset-probe", presign)
            unmount(s, base / "dataset-probe")
            (base / "dataset-probe").rmdir()
            return [(v, f"lakefs://{demo}-eval/{v}/") for v in versions], {"supported": True, **m}
        except MountError as e:
            result = {"supported": False, "error": str(e)}
    # The source commit behind each release: C1 for v1, C2 for v2.
    tags = {"v1": "fleet-c1", "v2": "fleet-c2"}
    return ([(f"C{v[1:]}", f"lakefs://{demo}-fleet/{resolve_tag(s, f'{demo}-fleet', tags[v])}/")
             for v in versions], result)


@contextmanager
def mounted(s, pairs: list[tuple[str, str]], presign: bool = True, keep: bool = False):
    """Mount each (name, uri) into base_dir/<name>; always unmount afterwards unless keep=True."""
    mounts = {}
    try:
        for name, uri in pairs:
            mounts[name] = mount(s, uri, s["base_dir"] / name.lower(), presign)
        yield mounts
    finally:
        if not keep:
            for m in mounts.values():
                unmount(s, Path(m["directory"]))
                Path(m["directory"]).rmdir()
                shutil.rmtree(m["cache_dir"], ignore_errors=True)


def lazy_read(mount_info: dict, rel: str) -> dict:
    """Open one file through the mount and measure what the cache did."""
    d, cache = Path(mount_info["directory"]), Path(mount_info["cache_dir"])
    before = dir_bytes(cache)
    t0 = time.monotonic()
    data = (d / rel).read_bytes()
    cold = time.monotonic() - t0
    after = dir_bytes(cache)
    t0 = time.monotonic()
    (d / rel).read_bytes()
    warm = time.monotonic() - t0
    return {"path": rel, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
            "cache_bytes_before_open": before, "cache_bytes_after_open": after,
            "cold_read_ms": round(cold * 1000, 1), "warm_read_ms": round(warm * 1000, 1), "data": data}


def mount_demo(everest: str | None = None, base_dir: str | None = None, presign: bool = True,
               source: bool = False, keep: bool = False) -> dict:
    """Mount two versions side by side, read the same relative path in both, then unmount."""
    s = settings()
    if everest and everest != "everest":
        s["everest"] = everest
    if base_dir:
        s["base_dir"] = Path(base_dir)
    version = everest_available(s["everest"])
    if not version:
        raise MountError(f"Everest binary '{s['everest']}' not found or not usable here")
    pairs, dataset_result = targets(s, try_dataset=not source, presign=presign)
    report = {"everest": version, "protocol": s["protocol"], "endpoint": s["endpoint"], "presign": presign,
              "dataset_mount": dataset_result}
    rel, clip_path = "labels/E017.json", "episodes/E017/frames.gif"
    with mounted(s, pairs, presign, keep) as mounts:
        first = mounts[pairs[0][0]]
        d1 = Path(first["directory"])
        report["browse"] = sorted(p.name for p in d1.iterdir())
        report["episodes_visible"] = len(list((d1 / "episodes").iterdir()))
        report["same_path_both_versions"] = {
            name: json.loads((Path(m["directory"]) / rel).read_text())["label"] for name, m in mounts.items()}
        listed = sum(p.stat().st_size for p in (d1 / "episodes").rglob("*") if p.is_file())
        lazy = lazy_read(first, clip_path)
        lazy.pop("data")
        report["lazy_access"] = {**lazy, "bytes_listed_under_episodes": listed,
                                 "note": "the cache grows by about one clip, not by the size of the folder"}
        report["telemetry_rows"] = (d1 / "episodes/E017/pre_cutoff.csv").read_text().count("\n") - 1
        report["mounts"] = mounts
    report["unmounted"] = not keep and not any(is_mounted(Path(m["directory"])) for m in report["mounts"].values())
    return report
