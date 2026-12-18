"""Verification and scoped cleanup.

Cleanup touches only resources this demo can prove it owns: its two
repositories (storage namespace under the demo prefix plus an ownership
marker), its Dataset (ownership tag in the description), its reader user and
policy, and its local work directory. It never deletes the bucket, the Postgres
volume, the dog-image sample or the Datasets backing prefix. Deleting a
repository in lakeFS leaves its objects in B2; `--purge-b2` removes those too,
and only under `<demo id>/`.
"""

from __future__ import annotations

import json
import shutil

import lakefs
from lakefs_enterprise_sdk.exceptions import ApiException

from . import demo
from . import lakefs_io as io_
from .config import Config, redact_bucket


def list_runs(cfg: Config) -> list[dict]:
    if not io_.repo_exists(cfg, cfg.results_repo):
        return []
    repo = lakefs.Repository(cfg.results_repo, client=io_.client(cfg))
    out = []
    for t in repo.tags():
        if t.id.startswith("run-"):
            run_id = t.id[4:]
            rec = demo.load_run(cfg, run_id)
            out.append({"run_id": run_id, "model": rec["model"]["name"],
                        "version": rec["evaluation"]["version"],
                        "score": f"{rec['result']['correct']}/{rec['result']['total']}",
                        "predictions_source": rec["predictions_source"]["kind"]})
    return sorted(out, key=lambda r: (r["model"], r["version"], r["run_id"]))


def verify(cfg: Config) -> dict:
    checks = []

    def check(name, fn):
        try:
            checks.append({"check": name, "ok": True, "detail": fn()})
        except Exception as e:  # noqa: BLE001
            checks.append({"check": name, "ok": False, "detail": f"{type(e).__name__}: {e}"})

    check("C1 matches its capture manifest", lambda: demo.verify_capture_at(cfg, demo.c1(cfg)))
    check("B2 holds the exact bytes behind E017's clip", lambda: _b2_proof(cfg))
    check("Dataset v1 is pinned to C1", lambda: demo.release_manifest(cfg, "v1"))
    check("Dataset v2 repins only the corrected label", lambda: _v2(cfg))
    # Replaying downloads every input again (each a B2 Class B transaction), so only the
    # inference runs are replayed. A reuse run is checked against the run it reused.
    for run in _safe_runs(cfg, checks):
        if run["predictions_source"] == "inference":
            check(f"replay {run['run_id']}", lambda r=run: _replay_brief(cfg, r["run_id"]))
        else:
            check(f"{run['run_id']} reuses verified predictions", lambda r=run: _reuse(cfg, r["run_id"]))
    return {"ok": all(c["ok"] for c in checks), "checks": checks}


def _reuse(cfg, run_id):
    rec = demo.load_run(cfg, run_id)
    src = demo.load_run(cfg, rec["predictions_source"]["from_run"])
    if rec["predictions"] != src["predictions"] or not rec["predictions_source"].get("verified_by_inference_rerun"):
        raise RuntimeError(f"{run_id} does not carry the verified predictions of {src['run_id']}")
    return f"same predictions as {src['run_id']}, scored on {rec['evaluation']['version']}"


def _b2_proof(cfg):
    commit = demo.c1(cfg)
    manifest = json.loads(io_.read(cfg, cfg.source_repo, commit, "manifests/sha256.json"))["files"]
    clip = "episodes/E017/frames.gif"
    return io_.verify_in_b2(cfg, cfg.source_repo, commit, clip, manifest[clip])


def _v2(cfg):
    c1, c2 = demo.c1(cfg), demo.c2(cfg)
    if c2 is None:
        raise RuntimeError("C2 does not exist yet")
    ds = io_.get_dataset(cfg, cfg.dataset, "v2")
    items = demo._strip(io_.dataset_items(ds))
    moved = [i["target"] for i in items if i["commit"] != c1]
    if moved != [demo.FIX_PATH] or items != demo.release_items(cfg, {demo.FIX_PATH: c2}, c1):
        raise RuntimeError(f"unexpected v2 pins: {moved}")
    return {"repinned_to_c2": moved, "items": len(items)}


def _safe_runs(cfg, checks):
    try:
        return list_runs(cfg)
    except Exception as e:  # noqa: BLE001
        checks.append({"check": "list runs", "ok": False, "detail": f"{type(e).__name__}: {e}"})
        return []


def _replay_brief(cfg, run_id):
    r = demo.replay(cfg, run_id)
    return f"{r['correct']}/{r['total']} on {r['dataset']} {r['version']}, predictions match"


def cleanup(cfg: Config, yes: bool = False, purge_b2: bool = False) -> dict:
    plan, done, skipped = [], [], []

    ds = io_.get_dataset(cfg, cfg.dataset)
    if ds is not None:
        try:
            demo._check_dataset_owner(cfg, ds)
            plan.append(("dataset", cfg.dataset))
        except io_.OwnershipError as e:
            skipped.append(str(e))
    for name, kind in ((cfg.source_repo, "fleet"), (cfg.results_repo, "results")):
        if io_.repo_exists(cfg, name):
            try:
                io_.check_repo_ownership(cfg, lakefs.Repository(name, client=io_.client(cfg)), kind)
                plan.append(("repository", name))
            except io_.OwnershipError as e:
                skipped.append(str(e))
    api = io_.auth_api(cfg)
    try:
        api.get_user(cfg.reader_user)
        if cfg.reader_policy in [p.id for p in api.list_user_policies(cfg.reader_user).results]:
            plan.append(("user", cfg.reader_user))
        else:
            skipped.append(f"user {cfg.reader_user} is not ours (policy not attached)")
    except ApiException as e:
        if e.status != 404:
            raise
    try:
        pol = api.get_policy(cfg.reader_policy)
        if all(cfg.dataset in s.resource for s in pol.statement):
            plan.append(("policy", cfg.reader_policy))
        else:
            skipped.append(f"policy {cfg.reader_policy} is not ours")
    except ApiException as e:
        if e.status != 404:
            raise
    if cfg.work_dir.exists():
        plan.append(("local work dir", str(cfg.work_dir)))
    b2_keys = []
    if purge_b2:
        s3 = io_.b2_client(cfg)
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=cfg.b2_bucket, Prefix=cfg.b2_prefix):
            b2_keys += [o["Key"] for o in page.get("Contents", [])]
        plan.append(("B2 objects", f"{len(b2_keys)} under {redact_bucket(cfg.b2_bucket, cfg.b2_bucket)}/"
                                   f"{cfg.b2_prefix}"))

    if not yes:
        return {"dry_run": True, "would_delete": plan, "skipped_not_ours": skipped,
                "hint": "re-run with --yes to delete"}

    for kind, name in plan:
        if kind == "dataset":
            io_.datasets_api(cfg).delete_dataset(name)
        elif kind == "repository":
            lakefs.Repository(name, client=io_.client(cfg)).delete()
        elif kind == "user":
            api.delete_user(name)
        elif kind == "policy":
            api.delete_policy(name)
        elif kind == "local work dir":
            shutil.rmtree(cfg.work_dir)
        elif kind == "B2 objects":
            s3 = io_.b2_client(cfg)
            for i in range(0, len(b2_keys), 1000):
                batch = [k for k in b2_keys[i:i + 1000] if k.startswith(cfg.b2_prefix)]
                s3.delete_objects(Bucket=cfg.b2_bucket, Delete={"Objects": [{"Key": k} for k in batch]})
        done.append((kind, name))
    notes = []
    if not purge_b2:
        notes.append(f"Objects under the demo's B2 prefix '{cfg.b2_prefix}' were left in place; "
                     "add --purge-b2 to remove them.")
    return {"dry_run": False, "deleted": done, "skipped_not_ours": skipped, "notes": notes}
