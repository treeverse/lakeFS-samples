"""Optional extension: ingest from a high-performance staging directory.

An operator supplies an existing, already-mounted working directory (for
example an Everpure FlashBlade NFS export). The demo writes a new capture into
its own temporary sub-directory there, ingests it into the B2-backed lakeFS
repository with a checksum check at every hop, evicts only the files it created,
and then reopens both the new data and a historical version through lakeFS.

This is an application-level copy. It does not test native replication,
automatic tiering or cross-backend versioning, and a run against a local disk
is not evidence of anything about FlashBlade.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import lakefs

from . import demo
from . import fixture as fx
from . import lakefs_io as io_
from .config import Config
from .util import IntegrityError, sha256_hex

NEW_EPISODE = "E022"


def _new_capture() -> dict[str, bytes]:
    spec = replace(fx.excluded_specs()[0], episode_id=NEW_EPISODE, split="staging", stall_s=2, index=122)
    ep = fx.build_episode(spec)
    return {
        f"episodes/{NEW_EPISODE}/pre_cutoff.csv": fx.pre_cutoff_csv(ep),
        f"episodes/{NEW_EPISODE}/telemetry.csv": fx.full_telemetry_csv(ep),
        f"episodes/{NEW_EPISODE}/frames.gif": fx.clip_gif(ep),
        f"labels/{NEW_EPISODE}.json": (json.dumps(fx.label_record(ep, fx.AUTONOMOUS), indent=2) + "\n").encode(),
        f"private/operator-events/{NEW_EPISODE}.json": (json.dumps(
            {"episode_id": NEW_EPISODE, "events": []}, indent=2) + "\n").encode(),
    }


def ingest_from_staging(cfg: Config, staging_dir: str, label: str = "local directory") -> dict:
    root = Path(staging_dir)
    if not root.is_dir():
        raise FileNotFoundError(f"{root} is not an existing directory; mount the staging export first")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    work = root / f"{cfg.demo_id}-staging-{stamp}"
    work.mkdir()                                     # ours alone; fails if it somehow exists
    created: list[Path] = []
    try:
        files = _new_capture()
        expected = {rel: sha256_hex(b) for rel, b in files.items()}
        for rel, data in files.items():
            p = work / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            created.append(p)
        # Read back from the staging directory before ingesting: catches a short or torn write.
        for rel, sha in expected.items():
            if sha256_hex((work / rel).read_bytes()) != sha:
                raise IntegrityError(f"{rel} changed between write and read-back in {label}")

        commit1 = demo.c1(cfg)
        repo = lakefs.Repository(cfg.source_repo, client=io_.client(cfg))
        branch = repo.branch(f"staging-{stamp}").create(source_reference=commit1)
        for rel in sorted(expected):
            data = (work / rel).read_bytes()
            io_.upload_if_changed(branch, rel, data, expected[rel], io_.content_type_for(rel))
            if sha256_hex(io_.read(cfg, cfg.source_repo, branch.id, rel)) != expected[rel]:
                raise IntegrityError(f"{rel} differs after upload to lakeFS")
        ref = branch.commit(message=f"Ingest {NEW_EPISODE} from staging ({label})",
                            metadata={"staging_label": label, "files": str(len(expected)),
                                      "sha256_manifest": sha256_hex(json.dumps(expected, sort_keys=True).encode())})
        staged_commit = ref.get_commit().id
    finally:
        # Evict: remove exactly the files this run created, then its own empty directories.
        for p in created:
            p.unlink(missing_ok=True)
        for d in sorted((p for p in work.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True):
            d.rmdir()
        work.rmdir()

    reopened = {rel: sha256_hex(io_.read(cfg, cfg.source_repo, staged_commit, rel)) == sha
                for rel, sha in expected.items()}
    manifest = json.loads(io_.read(cfg, cfg.source_repo, commit1, "manifests/sha256.json"))["files"]
    hist = "episodes/E017/frames.gif"
    report = {
        "staging_label": label,
        "staging_dir_evicted": not work.exists(),
        "files": len(expected),
        "lakefs_commit": staged_commit,
        "branch": f"staging-{stamp}",
        "reopened_after_eviction_sha256_ok": all(reopened.values()),
        "historical_version_reopened": {
            "ref": commit1, "path": hist,
            "sha256_ok": sha256_hex(io_.read(cfg, cfg.source_repo, commit1, hist)) == manifest[hist]},
        "b2_proof": io_.verify_in_b2(cfg, cfg.source_repo, staged_commit, f"episodes/{NEW_EPISODE}/frames.gif",
                                     expected[f"episodes/{NEW_EPISODE}/frames.gif"]),
        "link": cfg.ui(f"/repositories/{cfg.source_repo}/commits/{staged_commit}"),
    }
    report["caveat"] = (f"The staging label '{label}' is supplied by the operator; this code cannot tell what "
                        "hardware backs the directory. The run shows the application-level ingest path only. "
                        "Treat it as a FlashBlade result only if the directory really was a FlashBlade export.")
    return report
