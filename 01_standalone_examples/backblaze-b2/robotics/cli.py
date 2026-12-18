"""Command line for the robotics demo. Shares every function with the notebook.

Run inside the Jupyter container, from the sample folder:

    docker compose exec jupyter-notebook python -m robotics preflight
    docker compose exec jupyter-notebook python -m robotics run
    docker compose exec jupyter-notebook python -m robotics replay --run-id <id>
    docker compose exec jupyter-notebook python -m robotics verify
    docker compose exec jupyter-notebook python -m robotics cleanup --yes

`mount` runs on the host instead (see ROBOTICS.md).
"""

from __future__ import annotations

import argparse
import json
import sys


def _print(obj):
    print(json.dumps(obj, indent=2, sort_keys=True, default=str))


def _scenes(cfg, log):
    from . import demo

    out = {"scene1": demo.scene1_ingest(cfg, log)}
    out["scene2"] = demo.scene2_publish_v1(cfg, log)
    out["scene2_access"] = {k: v for k, v in demo.consumer_access(cfg).items() if k != "label_read_by_reader"}
    s3 = demo.scene3_baseline(cfg, log)
    out["scene3"] = {"fitted": s3["fitted"], "run_id": s3["run"]["run_id"],
                     "result": s3["run"]["record"]["result"]}
    out["scene4"] = demo.scene4_correct(cfg, log)
    out["scene4_inspect"] = demo.inspect_correction(cfg)
    s4 = demo.scene4_merge_and_publish_v2(cfg, log)
    out["scene4_publish"] = {k: s4[k] for k in ("c2", "reviewer_commit_id", "dataset_status", "repinned",
                                                 "versions")}
    s5 = demo.scene5_candidate(cfg, log)
    matrix = demo.score_matrix(cfg, s3["run"]["record"], s5["run"]["record"], log)
    out["scene5"] = {"cells": matrix["cells"], "deltas_points": matrix["deltas_points"]}
    return out


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m robotics", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("preflight", help="check settings, license, B2 access and ownership")
    sub.add_parser("setup", help="scenes 1-2: ingest the capture to B2 and publish Dataset v1")
    sub.add_parser("run", help="scenes 1-5 end to end (reuses anything already verified)")
    r = sub.add_parser("replay", help="scene 6: rebuild a registered run from its record")
    r.add_argument("--run-id", required=True)
    sub.add_parser("runs", help="list registered run IDs")
    sub.add_parser("verify", help="re-check releases, runs and the B2 object proof")
    m = sub.add_parser("manifest", help="print the release manifest for a Dataset version")
    m.add_argument("--version", required=True)
    c = sub.add_parser("cleanup", help="delete only this demo's lakeFS resources")
    c.add_argument("--yes", action="store_true", help="actually delete (default is a dry run)")
    c.add_argument("--purge-b2", action="store_true",
                   help="also delete objects under this demo's own B2 prefix")
    s = sub.add_parser("staging-ingest", help="optional: checksum-verified ingest from a staging directory")
    s.add_argument("--dir", required=True, help="an existing directory, e.g. a FlashBlade NFS mount")
    s.add_argument("--label", default="local directory",
                   help="what the directory is, for the report (e.g. 'FlashBlade NFS export')")
    mt = sub.add_parser("mount", help="host only: mount Dataset versions with lakeFS Mount (Everest)")
    mt.add_argument("--everest", default="everest")
    mt.add_argument("--dir", default=None,
                    help="where to create the mount folders (default ~/.cache/robotics-b2-demo/mounts); "
                         "inside the container, never under the bind-mounted notebooks folder")
    mt.add_argument("--no-presign", action="store_true", help="proxy reads through lakeFS")
    mt.add_argument("--source", action="store_true", help="mount the source tags instead of the Dataset")
    mt.add_argument("--keep", action="store_true", help="leave the mounts in place")
    args = p.parse_args(argv)

    if args.cmd == "mount":
        from .mount import mount_demo
        _print(mount_demo(args.everest, args.dir, presign=not args.no_presign, source=args.source,
                          keep=args.keep))
        return 0

    from . import config, demo, cleanup as cl

    cfg = config.load()
    log = lambda m: print(m, file=sys.stderr)  # noqa: E731
    if args.cmd == "preflight":
        checks = demo.preflight(cfg)
        for ch in checks:
            print(f"{'OK  ' if ch['ok'] else 'FAIL'}  {ch['check']}: {ch['detail']}")
        return 0 if all(ch["ok"] for ch in checks) else 1
    if args.cmd == "setup":
        _print({"scene1": demo.scene1_ingest(cfg, log), "scene2": demo.scene2_publish_v1(cfg, log)})
    elif args.cmd == "run":
        _print(_scenes(cfg, log))
        from .lakefs_io import READ_STATS
        log(f"object reads through lakeFS (each one a B2 download): {READ_STATS['lakefs_reads']}, "
            f"served from the in-process cache: {READ_STATS['cache_hits']}")
    elif args.cmd == "replay":
        _print(demo.replay(cfg, args.run_id))
        from .lakefs_io import READ_STATS
        log(f"object reads through lakeFS (each one a B2 download): {READ_STATS['lakefs_reads']}")
    elif args.cmd == "runs":
        _print(cl.list_runs(cfg))
    elif args.cmd == "verify":
        report = cl.verify(cfg)
        _print(report)
        return 0 if report["ok"] else 1
    elif args.cmd == "manifest":
        _print(demo.release_manifest(cfg, args.version))
    elif args.cmd == "cleanup":
        _print(cl.cleanup(cfg, yes=args.yes, purge_b2=args.purge_b2))
    elif args.cmd == "staging-ingest":
        from .staging import ingest_from_staging
        _print(ingest_from_staging(cfg, args.dir, args.label))
    return 0


def run():
    try:
        return main()
    except Exception as e:  # noqa: BLE001 - make the B2 cap error readable, re-raise everything else
        if "cap exceeded" in str(e):
            from .demo import B2_CAP_HINT
            print(f"error: {B2_CAP_HINT}", file=sys.stderr)
            return 2
        raise


if __name__ == "__main__":
    sys.exit(run())
