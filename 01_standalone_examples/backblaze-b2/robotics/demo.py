"""The six scenes of the robotics demo.

Each scene is idempotent. A second run, or a run that resumes after an
interruption, finds what an earlier run verified and reuses it: no duplicate
uploads, no empty commits, no duplicate Dataset versions, and never a v1
published over v2.
"""

from __future__ import annotations

import csv
import io
import json
import platform
import re
import shutil
from datetime import datetime, timezone
from importlib import metadata as pkg_metadata

import lakefs

from . import fixture as fx
from . import lakefs_io as io_
from . import models
from .config import Config
from .features import extract_features
from .scoring import SCORING_CONFIG, score
from .util import IntegrityError, canonical_json, sha256_hex, source_hash

TAG_C1 = "fleet-c1"
TAG_C2 = "fleet-c2"
INGEST_BRANCH = "ingest-capture"
FIX_BRANCH = "fix-e017-label"
FIX_PATH = f"labels/{fx.FEATURED}.json"
FIX_MESSAGE = "Correct E017 to assisted after the operator log confirmed a takeover before delivery."
REVIEWER = "annotator-b"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _log(log, msg):
    if log:
        log(msg)


# =========================================================================== #
# Preflight
# =========================================================================== #

def preflight(cfg: Config) -> list[dict]:
    checks = []

    def check(name, fn):
        try:
            detail = fn()
            checks.append({"check": name, "ok": True, "detail": detail})
        except Exception as e:  # noqa: BLE001 - preflight reports every failure
            checks.append({"check": name, "ok": False, "detail": explain(e)})

    check("B2 settings present", lambda: _require_b2(cfg))
    check("lakeFS reachable", lambda: f"lakeFS {io_.server_version(cfg)} at {cfg.lakefs_endpoint}")
    check("blockstore is S3-compatible (B2)", lambda: _blockstore(cfg))
    check("Datasets capability licensed", lambda: _datasets_licensed(cfg))
    check("B2 key can list this demo's prefix (read-only)", lambda: _b2_list(cfg))
    check("demo resources are ours or absent", lambda: _ownership(cfg))
    return checks


B2_CAP_HINT = ("Backblaze B2 refused the download because the account's daily download or Class B "
               "transaction cap is reached. Raise it under Caps & Alerts in the B2 console, or wait for "
               "the daily reset at 00:00 GMT.")


def explain(e: Exception) -> str:
    text = f"{type(e).__name__}: {e}"
    if "cap exceeded" in text:
        return f"{B2_CAP_HINT} ({text[:160]}...)"
    return text


def _require_b2(cfg):
    missing = [k for k, v in {"B2_REGION": cfg.b2_region, "B2_BUCKET": cfg.b2_bucket,
                              "B2_KEY_ID": cfg.b2_key_id, "B2_APP_KEY": cfg.b2_app_key}.items() if not v]
    if missing:
        raise RuntimeError(f"missing {missing}")
    return f"endpoint {cfg.b2_endpoint}, demo prefix {cfg.b2_prefix}"


def _blockstore(cfg):
    sc = io_.client(cfg).storage_config
    if sc.blockstore_type != "s3":
        raise RuntimeError(f"blockstore type is {sc.blockstore_type}")
    return "type s3 (the adapter type; the B2 object check in scene 1 proves the bytes are in B2)"


def _datasets_licensed(cfg):
    io_.datasets_api(cfg).list_datasets(amount=1)
    return "list datasets succeeded"


def _b2_list(cfg):
    r = io_.b2_client(cfg).list_objects_v2(Bucket=cfg.b2_bucket, Prefix=cfg.b2_prefix, MaxKeys=1000)
    return f"{r.get('KeyCount', 0)}{'+' if r.get('IsTruncated') else ''} objects under {cfg.b2_prefix}"


def _ownership(cfg):
    found = []
    for name, kind in ((cfg.source_repo, "fleet"), (cfg.results_repo, "results")):
        if io_.repo_exists(cfg, name):
            io_.check_repo_ownership(cfg, lakefs.Repository(name, client=io_.client(cfg)), kind)
            found.append(name)
    ds = io_.get_dataset(cfg, cfg.dataset)
    if ds is not None:
        _check_dataset_owner(cfg, ds)
        found.append(cfg.dataset)
    return f"reusing {found}" if found else "nothing yet; setup will create everything"


# =========================================================================== #
# Scene 1 - keep the fleet history on B2
# =========================================================================== #

def _capture_files(cfg: Config, log=None) -> dict[str, bytes]:
    """The local working set. Reuse a complete capture left by an interrupted run."""
    d = cfg.capture_dir
    manifest = d / "manifests" / "sha256.json"
    if manifest.exists():
        recorded = json.loads(manifest.read_text())["files"]
        files = {}
        for rel, sha in recorded.items():
            p = d / rel
            if not p.exists() or sha256_hex(p.read_bytes()) != sha:
                break
            files[rel] = p.read_bytes()
        else:
            files["manifests/sha256.json"] = manifest.read_bytes()
            _log(log, f"Reusing the local capture in {d}")
            return files
    if d.exists():
        shutil.rmtree(d)
    fx.write_capture(d)
    _log(log, f"Generated the capture in {d}")
    return {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file()}


def verify_capture_at(cfg: Config, commit: str) -> dict:
    manifest = json.loads(io_.read(cfg, cfg.source_repo, commit, "manifests/sha256.json"))
    files = manifest["files"]
    for rel, sha in files.items():
        info = io_.stat(cfg, cfg.source_repo, commit, rel)
        if (info.metadata or {}).get("sha256") != sha:
            raise IntegrityError(f"{rel} at {commit[:12]} does not match the capture manifest")
    return {"files": len(files) + 1, "fixture_version": manifest["fixture_version"], "seed": manifest["seed"]}


def scene1_ingest(cfg: Config, log=print) -> dict:
    fleet, created = io_.ensure_repo(cfg, cfg.source_repo, "fleet")
    io_.ensure_repo(cfg, cfg.results_repo, "results")
    out = {"repository": cfg.source_repo, "created_repository": created}

    c1 = io_.tag_commit(cfg, cfg.source_repo, TAG_C1)
    if c1:
        out.update(status="reused", c1=c1, verified=verify_capture_at(cfg, c1), uploaded=0)
        _log(log, f"C1 already exists ({c1[:12]}) and matches its manifest - nothing to upload")
    else:
        files = _capture_files(cfg, log)
        branch = fleet.branch(INGEST_BRANCH).create(source_reference="main", exist_ok=True)
        uploaded = 0
        for rel in sorted(files):
            data = files[rel]
            uploaded += io_.upload_if_changed(branch, rel, data, sha256_hex(data), io_.content_type_for(rel))
        _log(log, f"Uploaded {uploaded} of {len(files)} files through lakeFS to branch {INGEST_BRANCH}")
        if any(branch.uncommitted(max_amount=1)):
            branch.commit(message=f"Ingest fleet capture: {len(fx.all_specs())} synthetic episodes",
                          metadata={"fixture_version": fx.FIXTURE_VERSION, "seed": str(fx.SEED),
                                    "fixture_sha256": fx.fixture_digest(files)})
        main = fleet.branch("main")
        if any(main.diff(branch, max_amount=1)):
            branch.merge_into(main, message=f"Merge {INGEST_BRANCH}: fleet capture")
        c1 = main.get_commit().id
        verified = verify_capture_at(cfg, c1)
        io_.create_tag(cfg, cfg.source_repo, TAG_C1, c1)
        out.update(status="created", c1=c1, verified=verified, uploaded=uploaded)

    manifest = json.loads(io_.read(cfg, cfg.source_repo, c1, "manifests/sha256.json"))["files"]
    clip = f"episodes/{fx.FEATURED}/frames.gif"
    out["b2_proof"] = io_.verify_in_b2(cfg, cfg.source_repo, c1, clip, manifest[clip])
    out["b2_inventory"] = io_.b2_inventory(cfg, cfg.source_repo)
    out["metadata_store"] = {
        "branches": sorted(b.id for b in fleet.branches()),
        "tags": sorted(t.id for t in fleet.tags()),
        "commits_on_main": sum(1 for _ in fleet.ref("main").log()),
    }

    # The capture directory is the disposable working set. Clear it, then show
    # the operator evidence and the full recording are still there in lakeFS.
    if cfg.capture_dir.exists() and cfg.work_dir in cfg.capture_dir.parents:
        shutil.rmtree(cfg.capture_dir)
    out["capture_dir_cleared"] = not cfg.capture_dir.exists()
    kept = []
    for rel in (f"private/operator-events/{fx.FEATURED}.json", f"episodes/{fx.FEATURED}/telemetry.csv", clip):
        data = io_.read(cfg, cfg.source_repo, c1, rel)
        kept.append({"path": rel, "bytes": len(data), "sha256_matches": sha256_hex(data) == manifest[rel]})
    out["kept_in_lakefs"] = kept
    out["links"] = {"C1": cfg.ui(f"/repositories/{cfg.source_repo}/commits/{c1}"),
                    "objects": cfg.ui(f"/repositories/{cfg.source_repo}/objects?ref={c1}")}
    return out


def c1(cfg: Config) -> str:
    commit = io_.tag_commit(cfg, cfg.source_repo, TAG_C1)
    if not commit:
        raise IntegrityError("C1 does not exist yet: run scene 1 (setup) first")
    return commit


def c2(cfg: Config) -> str | None:
    return io_.tag_commit(cfg, cfg.source_repo, TAG_C2)


# =========================================================================== #
# Scene 2 - give an engineer just the data they need
# =========================================================================== #

def release_items(cfg: Config, pins: dict[str, str], default_commit: str) -> list[dict]:
    """The approved slice: clips, pre-cutoff inputs, labels and the evaluation manifest.

    Targets keep their relative paths, so repeated file names never collide.
    """
    split = json.loads(io_.read(cfg, cfg.source_repo, default_commit, "splits/eval.json"))
    paths = ["splits/eval.json", "features/definition.json"]
    for e in split["episodes"]:
        paths += [e["media"], e["inputs"], e["label"]]
    return sorted(({"target": p, "repository": cfg.source_repo, "commit": pins.get(p, default_commit),
                    "path": p} for p in paths), key=lambda r: r["target"])


def _description(cfg):
    return (f"Evaluation cohort for the intervention predictor (20 synthetic episodes). "
            f"{cfg.ownership_tag}")


def _check_dataset_owner(cfg, ds):
    if cfg.ownership_tag not in (ds.description or ds.definition.description or ""):
        raise io_.OwnershipError(f"Dataset '{cfg.dataset}' exists but was not created by this demo")


def _strip(items):
    return [{k: i[k] for k in ("target", "repository", "commit", "path")} for i in items]


def scene2_publish_v1(cfg: Config, log=print) -> dict:
    commit1 = c1(cfg)
    expected = release_items(cfg, {}, commit1)
    ds = io_.get_dataset(cfg, cfg.dataset)
    if ds is None:
        io_.create_dataset(cfg, cfg.dataset, _description(cfg), expected,
                           message=f"v1: evaluation cohort as captured (source {commit1[:12]})")
        status = "published"
    else:
        _check_dataset_owner(cfg, ds)
        status = "reused"
    v1 = io_.get_dataset(cfg, cfg.dataset, "v1")
    if v1 is None or _strip(io_.dataset_items(v1)) != expected:
        raise IntegrityError(f"Dataset {cfg.dataset} v1 does not match the expected release pinned to C1")
    _log(log, f"Dataset {cfg.dataset} v1 {status}: {len(expected)} items pinned to {commit1[:12]}")
    unresolved = [i["target"] for i in io_.dataset_items(v1) if i["status"] not in (None, "ok")]
    return {"status": status, "dataset": cfg.dataset, "version": "v1", "items": len(expected),
            "pinned_to": commit1, "unresolved_items": unresolved,
            "uri": f"lakefs://{cfg.dataset}/v1/",
            "included_kinds": sorted({i["target"].split("/")[0] + "/" + i["target"].rsplit(".", 1)[-1]
                                      for i in expected}),
            "link": cfg.ui(f"/datasets/{cfg.dataset}")}


def consumer_access(cfg: Config) -> dict:
    """Read the release as a principal that can see only the Dataset."""
    key, secret = io_.ensure_reader(cfg)
    reader = io_.client(cfg, key, secret)
    admin = io_.client(cfg)
    commit1 = c1(cfg)
    label_v1 = io_.read(cfg, cfg.dataset, "v1", FIX_PATH, cl=reader)
    return {
        "reader": cfg.reader_user,
        "label_read_by_reader": json.loads(label_v1),
        "attempts": [
            {"who": cfg.reader_user, "what": "released label",
             **io_.try_read(cfg, reader, cfg.dataset, "v1", FIX_PATH)},
            {"who": cfg.reader_user, "what": "operator log, via the Dataset",
             **io_.try_read(cfg, reader, cfg.dataset, "v1", f"private/operator-events/{fx.FEATURED}.json")},
            {"who": "admin", "what": "operator log, via the Dataset",
             **io_.try_read(cfg, admin, cfg.dataset, "v1", f"private/operator-events/{fx.FEATURED}.json")},
            {"who": cfg.reader_user, "what": "operator log, in the source repository",
             **io_.try_read(cfg, reader, cfg.source_repo, commit1, f"private/operator-events/{fx.FEATURED}.json")},
            {"who": cfg.reader_user, "what": "training labels, in the source repository",
             **io_.try_read(cfg, reader, cfg.source_repo, commit1, "labels/T001.json")},
        ],
    }


def fetch_selected(cfg: Config, version: str, episode: str) -> dict:
    """The SDK path: fetch only the objects one engineer asked for, through lakeFS."""
    paths = [f"episodes/{episode}/pre_cutoff.csv", f"episodes/{episode}/frames.gif", f"labels/{episode}.json"]
    got = {p: io_.read(cfg, cfg.dataset, version, p) for p in paths}
    return {"uri": f"lakefs://{cfg.dataset}/{version}/", "fetched": {p: len(b) for p, b in got.items()},
            "objects_in_release": len(io_.dataset_items(io_.get_dataset(cfg, cfg.dataset, version))),
            "files": got}


# =========================================================================== #
# Scene 3 - train, evaluate, and register runs
# =========================================================================== #

def load_training(cfg: Config, ref: str) -> dict:
    split_bytes = io_.read(cfg, cfg.source_repo, ref, "splits/train.json")
    split = json.loads(split_bytes)
    rows = []
    for e in split["episodes"]:
        inputs = io_.read(cfg, cfg.source_repo, ref, e["inputs"])
        label = io_.read(cfg, cfg.source_repo, ref, e["label"])
        rows.append({"episode_id": e["episode_id"], "inputs": e["inputs"], "inputs_sha256": sha256_hex(inputs),
                     "label_path": e["label"], "label_sha256": sha256_hex(label),
                     **extract_features(inputs, split["cutoff_s"]),
                     "assisted": json.loads(label)["label"] == fx.ASSISTED})
    return {"repository": cfg.source_repo, "ref": ref, "split_sha256": sha256_hex(split_bytes), "episodes": rows}


def fit_models(training: dict) -> dict:
    return {m: models.fit(m, training["episodes"]) for m in models.MODELS}


def _deps(cfg) -> dict:
    out = {"python": platform.python_version()}
    for pkg in ("lakefs", "lakefs-enterprise-sdk", "boto3"):
        try:
            out[pkg] = pkg_metadata.version(pkg)
        except pkg_metadata.PackageNotFoundError:
            out[pkg] = None
    out["lakefs_server"] = io_.server_version(cfg)
    return out


def evaluate(cfg: Config, params: dict, version: str) -> dict:
    """Read inputs and labels through the released Dataset version and score."""
    if not re.fullmatch(r"v\d+", version):
        raise ValueError("evaluate needs an explicit Dataset version such as v1, never latest")
    ds = io_.get_dataset(cfg, cfg.dataset, version)
    if ds is None:
        raise IntegrityError(f"Dataset {cfg.dataset} has no version {version}")
    items = _strip(io_.dataset_items(ds))
    split_bytes = io_.read(cfg, cfg.dataset, version, "splits/eval.json")
    split = json.loads(split_bytes)
    ids = [e["episode_id"] for e in split["episodes"]]
    inputs, labels, preds = [], [], []
    for e in split["episodes"]:
        raw = io_.read(cfg, cfg.dataset, version, e["inputs"])
        lab = io_.read(cfg, cfg.dataset, version, e["label"])
        feats = extract_features(raw, split["cutoff_s"])
        inputs.append({"episode_id": e["episode_id"], "path": e["inputs"], "sha256": sha256_hex(raw)})
        labels.append({"episode_id": e["episode_id"], "path": e["label"], "sha256": sha256_hex(lab),
                       "label": json.loads(lab)["label"]})
        preds.append({"episode_id": e["episode_id"], **feats,
                      "predicted": fx.ASSISTED if models.predict(params, feats) else fx.AUTONOMOUS})
    return {"dataset": cfg.dataset, "version": version, "uri": f"lakefs://{cfg.dataset}/{version}/",
            "items": items, "source_commits": sorted({i["commit"] for i in items}),
            "split_sha256": sha256_hex(split_bytes), "cutoff_s": split["cutoff_s"], "episode_ids": ids,
            "inputs": inputs, "labels": labels, "predictions": preds}


def build_run(cfg: Config, model: str, params: dict, training: dict, ev: dict,
              predictions_source: dict | None = None) -> dict:
    result = score(ev["predictions"], ev["labels"], ev["episode_ids"])
    identity = {
        "model_hash": models.model_hash(params), "training_ref": training["ref"],
        "dataset": ev["dataset"], "version": ev["version"], "items": ev["items"],
        "inputs": ev["inputs"], "labels": [{k: l[k] for k in ("episode_id", "sha256")} for l in ev["labels"]],
        "code": source_hash(), "cutoff_s": ev["cutoff_s"], "scoring": SCORING_CONFIG,
        "predictions_source": predictions_source or {"kind": "inference"},
    }
    run_id = f"{model.lower()}-{ev['version']}-{sha256_hex(canonical_json(identity))[:10]}"
    return {
        "run_id": run_id,
        "synthetic": True,
        "model": {"name": model, "description": models.DESCRIPTIONS[model], "params": params,
                  "sha256": models.model_hash(params)},
        "training": {"repository": training["repository"], "ref": training["ref"],
                     "split_sha256": training["split_sha256"],
                     "episodes": [{k: r[k] for k in ("episode_id", "inputs", "inputs_sha256", "label_sha256",
                                                     "stall_seconds", "obstructed", "assisted")}
                                  for r in training["episodes"]]},
        "evaluation": {k: ev[k] for k in ("dataset", "version", "uri", "items", "source_commits",
                                          "split_sha256", "episode_ids", "inputs", "labels")},
        "predictions": ev["predictions"],
        "predictions_source": predictions_source or {"kind": "inference"},
        "result": {k: result[k] for k in ("correct", "total", "accuracy")},
        "per_episode": result["per_episode"],
        "code": {"source_sha256": source_hash(), "fixture_version": fx.FIXTURE_VERSION},
        "dependencies": _deps(cfg),
        "seed": fx.SEED,
        "cutoff_s": ev["cutoff_s"],
        "feature_definition": "features/definition.json",
        "scoring": SCORING_CONFIG,
    }


def _comparable(run: dict) -> dict:
    return {k: run[k] for k in ("run_id", "model", "evaluation", "predictions", "result", "training")}


def register_run(cfg: Config, run: dict, log=print) -> dict:
    """Store the run in the results repository and tag its commit with the run ID."""
    run_id = run["run_id"]
    tag = f"run-{run_id}"
    existing = io_.tag_commit(cfg, cfg.results_repo, tag)
    if existing:
        stored = json.loads(io_.read(cfg, cfg.results_repo, existing, f"runs/{run_id}/run.json"))
        if _comparable(stored) != _comparable(run):
            raise IntegrityError(f"run {run_id} is registered with different contents")
        _log(log, f"Run {run_id} already registered at {existing[:12]} - reused")
        return {"run_id": run_id, "commit": existing, "status": "reused", "record": stored}

    run = {**run, "registered_at": _now()}
    results = lakefs.Repository(cfg.results_repo, client=io_.client(cfg))
    main = results.branch("main")
    files = {
        f"runs/{run_id}/run.json": (json.dumps(run, indent=2, sort_keys=True) + "\n").encode(),
        f"runs/{run_id}/model.json": (json.dumps(run["model"], indent=2, sort_keys=True) + "\n").encode(),
        f"runs/{run_id}/predictions.csv": _predictions_csv(run["per_episode"]),
    }
    prior = _find_run_commit(cfg, run_id)
    if prior is None:
        for rel, data in files.items():
            # A run interrupted before its commit left these staged; keep the first registration time.
            if rel.endswith("run.json"):
                try:
                    staged = json.loads(io_.read(cfg, cfg.results_repo, "main", rel))
                    if _comparable(staged) == _comparable(run):
                        continue
                except lakefs.exceptions.NotFoundException:
                    pass
            io_.upload_if_changed(main, rel, data, sha256_hex(data), io_.content_type_for(rel))
        if any(main.uncommitted(max_amount=1)):
            r = run["result"]
            main.commit(message=f"Register run {run_id}: model {run['model']['name']} on "
                                f"{run['evaluation']['dataset']} {run['evaluation']['version']} "
                                f"-> {r['correct']}/{r['total']}",
                        metadata={"run_id": run_id, "dataset_version": run["evaluation"]["version"]})
        prior = _find_run_commit(cfg, run_id)
    io_.create_tag(cfg, cfg.results_repo, tag, prior)
    stored = json.loads(io_.read(cfg, cfg.results_repo, prior, f"runs/{run_id}/run.json"))
    _log(log, f"Registered run {run_id} at {prior[:12]}")
    return {"run_id": run_id, "commit": prior, "status": "registered", "record": stored}


def _find_run_commit(cfg, run_id):
    for c in lakefs.Repository(cfg.results_repo, client=io_.client(cfg)).ref("main").log(max_amount=500):
        if (c.metadata or {}).get("run_id") == run_id:
            return c.id
    return None


def _predictions_csv(rows) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=["episode_id", "predicted", "label", "correct"], lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def scene3_baseline(cfg: Config, log=print) -> dict:
    training = load_training(cfg, c1(cfg))
    fitted = fit_models(training)
    ev = evaluate(cfg, fitted["A"], "v1")
    reg = register_run(cfg, build_run(cfg, "A", fitted["A"], training, ev), log)
    return {"fitted": fitted, "training_ref": training["ref"], "run": reg, **_run_links(cfg, reg)}


def _run_links(cfg, reg):
    return {"run_link": cfg.ui(f"/repositories/{cfg.results_repo}/objects?ref=run-{reg['run_id']}"
                               f"&path=runs/{reg['run_id']}/"),
            "dataset_link": cfg.ui(f"/datasets/{cfg.dataset}")}


# =========================================================================== #
# Scene 4 - audit one correction
# =========================================================================== #

def operator_evidence(cfg: Config, episode: str = fx.FEATURED) -> dict:
    """Authorized-engineer view: the operator log and full recording from the source commit."""
    commit1 = c1(cfg)
    return {
        "events": json.loads(io_.read(cfg, cfg.source_repo, commit1, f"private/operator-events/{episode}.json")),
        "telemetry": io_.read(cfg, cfg.source_repo, commit1, f"episodes/{episode}/telemetry.csv"),
        "clip": io_.read(cfg, cfg.source_repo, commit1, f"episodes/{episode}/frames.gif"),
        "label_c1": json.loads(io_.read(cfg, cfg.source_repo, commit1, f"labels/{episode}.json")),
    }


def scene4_correct(cfg: Config, log=print) -> dict:
    """Branch from C1 and change exactly one object. Does not merge."""
    commit1 = c1(cfg)
    repo = lakefs.Repository(cfg.source_repo, client=io_.client(cfg))
    branch = repo.branch(FIX_BRANCH)
    evidence = json.loads(io_.read(cfg, cfg.source_repo, commit1, f"private/operator-events/{fx.FEATURED}.json"))
    takeover = next(e for e in evidence["events"] if e["type"] == "takeover")

    merged = c2(cfg)
    if merged is None:
        branch.create(source_reference=commit1, exist_ok=True)
        head = branch.get_commit()
        if head.id == commit1:
            before = json.loads(io_.read(cfg, cfg.source_repo, FIX_BRANCH, FIX_PATH))
            after = {**before, "label": fx.ASSISTED, "source": "operator log review", "labeled_by": REVIEWER,
                     "labeled_at": _now()[:10], "previous_label": before["label"],
                     "evidence_event_id": takeover["event_id"], "evidence_ts": takeover["ts"]}
            data = (json.dumps(after, indent=2, sort_keys=True) + "\n").encode()
            io_.upload_if_changed(branch, FIX_PATH, data, sha256_hex(data), "application/json")
            branch.commit(message=FIX_MESSAGE, metadata={
                "evidence_event_id": takeover["event_id"], "evidence_ts": takeover["ts"],
                "reviewer_asserted": REVIEWER, "episode_id": fx.FEATURED})
            _log(log, f"Committed the correction on {FIX_BRANCH}")
        else:
            _log(log, f"The correction is already committed on {FIX_BRANCH}")
    review = _reviewer_commit(cfg, commit1)
    return {"reviewer_commit": io_.commit_info(cfg, cfg.source_repo, review), "evidence": takeover,
            "merged": merged is not None,
            "link": cfg.ui(f"/repositories/{cfg.source_repo}/commits/{review}")}


def _reviewer_commit(cfg, commit1) -> str:
    for c in lakefs.Repository(cfg.source_repo, client=io_.client(cfg)).ref(FIX_BRANCH).log(max_amount=20):
        if c.message == FIX_MESSAGE and commit1 in c.parents:
            return c.id
    raise IntegrityError(f"no correction commit on {FIX_BRANCH} with parent C1")


def inspect_correction(cfg: Config) -> dict:
    """Before merging: what changed, what did not, and where the bytes are."""
    commit1 = c1(cfg)
    review = _reviewer_commit(cfg, commit1)
    changes = io_.diff(cfg, cfg.source_repo, commit1, review)
    before = json.loads(io_.read(cfg, cfg.source_repo, commit1, FIX_PATH))
    after = json.loads(io_.read(cfg, cfg.source_repo, review, FIX_PATH))
    fields = [{"field": k, "before": before.get(k), "after": after.get(k)}
              for k in sorted(set(before) | set(after)) if before.get(k) != after.get(k)]

    unchanged = []
    for rel in (f"episodes/{fx.FEATURED}/frames.gif", f"episodes/{fx.FEATURED}/telemetry.csv",
                f"episodes/{fx.FEATURED}/pre_cutoff.csv", "splits/eval.json"):
        a = io_.stat(cfg, cfg.source_repo, commit1, rel)
        b = io_.stat(cfg, cfg.source_repo, review, rel)
        unchanged.append({"path": rel, "same_physical_address": a.physical_address == b.physical_address,
                          "same_checksum": a.checksum == b.checksum,
                          "same_sha256": (a.metadata or {}).get("sha256") == (b.metadata or {}).get("sha256")})

    main_head = "main"
    return {
        "reviewer_commit": io_.commit_info(cfg, cfg.source_repo, review),
        "object_diff": changes,
        "field_diff": fields,
        "label_on_main": json.loads(io_.read(cfg, cfg.source_repo, main_head, FIX_PATH))["label"],
        "label_in_v1": json.loads(io_.read(cfg, cfg.dataset, "v1", FIX_PATH))["label"],
        "label_on_branch": after["label"],
        "before": before, "after": after,
        "episode_lists_identical": io_.read(cfg, cfg.source_repo, commit1, "splits/eval.json")
                                   == io_.read(cfg, cfg.source_repo, review, "splits/eval.json"),
        "unchanged": unchanged,
        "compare_link": cfg.ui(f"/repositories/{cfg.source_repo}/compare?ref={commit1}&compare={review}"),
    }


def scene4_merge_and_publish_v2(cfg: Config, log=print) -> dict:
    commit1 = c1(cfg)
    review = _reviewer_commit(cfg, commit1)
    commit2 = c2(cfg)
    if commit2 is None:
        repo = lakefs.Repository(cfg.source_repo, client=io_.client(cfg))
        main = repo.branch("main")
        if any(main.diff(FIX_BRANCH, max_amount=1)):
            repo.branch(FIX_BRANCH).merge_into(main, message=f"Merge {FIX_BRANCH}: {FIX_MESSAGE}")
        commit2 = main.get_commit().id
        if json.loads(io_.read(cfg, cfg.source_repo, commit2, FIX_PATH))["label"] != fx.ASSISTED:
            raise IntegrityError("main does not carry the corrected label after the merge")
        io_.create_tag(cfg, cfg.source_repo, TAG_C2, commit2)
        _log(log, f"Merged the correction: main is now C2 {commit2[:12]}")

    # Unchanged items stay pinned to C1; only the corrected label moves to C2.
    expected = release_items(cfg, {FIX_PATH: commit2}, commit1)
    ds = io_.get_dataset(cfg, cfg.dataset)
    _check_dataset_owner(cfg, ds)
    if int(ds.version) == 1:
        io_.update_dataset(cfg, cfg.dataset, _description(cfg), expected,
                           message=f"v2: {fx.FEATURED} relabeled {fx.ASSISTED} "
                                   f"(operator event in commit {review[:12]})")
        status = "published"
    else:
        status = "reused"
    v2 = io_.get_dataset(cfg, cfg.dataset, "v2")
    if v2 is None or _strip(io_.dataset_items(v2)) != expected:
        raise IntegrityError(f"Dataset {cfg.dataset} v2 does not match the expected release")
    v1 = io_.get_dataset(cfg, cfg.dataset, "v1")
    if _strip(io_.dataset_items(v1)) != release_items(cfg, {}, commit1):
        raise IntegrityError("v1 changed after v2 was published")
    _log(log, f"Dataset {cfg.dataset} v2 {status}")

    d = io_.dataset_diff(cfg, cfg.dataset, "v1", "v2")
    return {
        "c2": commit2, "merge_commit": io_.commit_info(cfg, cfg.source_repo, commit2),
        "reviewer_commit_id": review, "dataset_status": status,
        "dataset_diff": d.to_dict() if hasattr(d, "to_dict") else d,
        "repinned": [i for i in expected if i["commit"] != commit1],
        "side_by_side": {
            v: json.loads(io_.read(cfg, cfg.dataset, v, FIX_PATH)) for v in ("v1", "v2")},
        "versions": [{"id": v.id, "message": v.message} for v in io_.dataset_versions(cfg, cfg.dataset)],
        "link": cfg.ui(f"/datasets/{cfg.dataset}"),
    }


# =========================================================================== #
# Scene 5 - what actually improved
# =========================================================================== #

def scene5_candidate(cfg: Config, log=print) -> dict:
    training = load_training(cfg, c1(cfg))
    fitted = fit_models(training)
    ev = evaluate(cfg, fitted["B"], "v2")
    reg = register_run(cfg, build_run(cfg, "B", fitted["B"], training, ev), log)
    return {"run": reg, **_run_links(cfg, reg)}


def cross_score(cfg: Config, source_run: dict, version: str, log=print) -> dict:
    """Score saved predictions against another label version, then verify by rerunning inference."""
    params = source_run["model"]["params"]
    training = load_training(cfg, source_run["training"]["ref"])
    ev = evaluate(cfg, params, version)     # independent inference on this version's inputs
    rerun = {p["episode_id"]: p["predicted"] for p in ev["predictions"]}
    saved = {p["episode_id"]: p["predicted"] for p in source_run["predictions"]}
    same_inputs = ({i["episode_id"]: i["sha256"] for i in ev["inputs"]}
                   == {i["episode_id"]: i["sha256"] for i in source_run["evaluation"]["inputs"]})
    if not same_inputs or rerun != saved:
        raise IntegrityError("inputs differ between versions, so saved predictions cannot be reused")
    ev["predictions"] = source_run["predictions"]   # the saved predictions, now verified
    src = {"kind": "reused", "from_run": source_run["run_id"], "verified_by_inference_rerun": True}
    model = source_run["model"]["name"]
    return register_run(cfg, build_run(cfg, model, params, training, ev, src), log)


def load_run(cfg: Config, run_id: str) -> dict:
    commit = io_.tag_commit(cfg, cfg.results_repo, f"run-{run_id}")
    if commit is None:
        raise IntegrityError(f"no run registered with ID {run_id}")
    return json.loads(io_.read(cfg, cfg.results_repo, commit, f"runs/{run_id}/run.json"))


def score_matrix(cfg: Config, a_v1: dict, b_v2: dict, log=print) -> dict:
    a_v2 = cross_score(cfg, a_v1, "v2", log)["record"]
    b_v1 = cross_score(cfg, b_v2, "v1", log)["record"]
    cells = {("A", "v1"): a_v1, ("A", "v2"): a_v2, ("B", "v1"): b_v1, ("B", "v2"): b_v2}
    acc = {k: r["result"]["accuracy"] for k, r in cells.items()}
    pts = lambda x: round(100 * x)  # noqa: E731
    deltas = {
        "headline (A/v1 -> B/v2)": pts(acc[("B", "v2")] - acc[("A", "v1")]),
        "labels, holding A": pts(acc[("A", "v2")] - acc[("A", "v1")]),
        "model, holding v2": pts(acc[("B", "v2")] - acc[("A", "v2")]),
        "model, holding v1 (reverse)": pts(acc[("B", "v1")] - acc[("A", "v1")]),
        "labels, holding B (reverse)": pts(acc[("B", "v2")] - acc[("B", "v1")]),
    }
    return {"cells": {f"{m}/{v}": {"run_id": r["run_id"], "correct": r["result"]["correct"],
                                   "total": r["result"]["total"], "accuracy": r["result"]["accuracy"],
                                   "predictions_source": r["predictions_source"]}
                      for (m, v), r in cells.items()},
            "deltas_points": deltas,
            "per_episode": {f"{m}/{v}": {p["episode_id"]: p for p in r["per_episode"]} for (m, v), r in cells.items()},
            "features": {p["episode_id"]: {"stall_seconds": p["stall_seconds"], "obstructed": p["obstructed"]}
                         for p in a_v1["predictions"]}}


# =========================================================================== #
# Scene 6 - replay the past, hand off a release
# =========================================================================== #

def replay(cfg: Config, run_id: str) -> dict:
    """Rebuild a run from its record alone. Fails loudly on any missing ref or hash mismatch."""
    target = cfg.cache_dir / run_id
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)

    commit = io_.tag_commit(cfg, cfg.results_repo, f"run-{run_id}")
    if commit is None:
        raise IntegrityError(f"no run registered with ID {run_id}")
    rec = json.loads(io_.read(cfg, cfg.results_repo, commit, f"runs/{run_id}/run.json"))
    if rec.get("run_id") != run_id:
        raise IntegrityError(f"the record tagged run-{run_id} is for {rec.get('run_id')}")
    return {**replay_record(cfg, rec, target), "results_commit": commit}


def replay_record(cfg: Config, rec: dict, target=None) -> dict:
    """Replay from a run record. Every read uses a recorded version or full commit ID."""
    run_id = rec["run_id"]
    if target is None:
        target = cfg.cache_dir / f"{run_id}-check"
        if target.exists():
            shutil.rmtree(target)
        target.mkdir(parents=True)
    ev = rec["evaluation"]
    version = ev["version"]
    if not re.fullmatch(r"v\d+", version):
        raise IntegrityError(f"run {run_id} does not record an explicit Dataset version")

    ds = io_.get_dataset(cfg, ev["dataset"], version)
    if ds is None:
        raise IntegrityError(f"Dataset {ev['dataset']} {version} is missing")
    if _strip(io_.dataset_items(ds)) != ev["items"]:
        raise IntegrityError(f"Dataset {ev['dataset']} {version} no longer resolves to the recorded commits")

    def fetch(repo, ref, path, sha):
        data = io_.read(cfg, repo, ref, path, fresh=True)    # replay never trusts a cache
        if sha256_hex(data) != sha:
            raise IntegrityError(f"hash mismatch for lakefs://{repo}/{ref}/{path}")
        local = target / repo / ref / path
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(data)
        return data

    split = json.loads(fetch(ev["dataset"], version, "splits/eval.json", ev["split_sha256"]))
    if [e["episode_id"] for e in split["episodes"]] != ev["episode_ids"]:
        raise IntegrityError("the evaluation manifest lists different episodes")

    tr = rec["training"]
    if not re.fullmatch(r"[0-9a-f]{64}", tr["ref"]):
        raise IntegrityError("the training reference is not a full commit ID")
    fetch(tr["repository"], tr["ref"], "splits/train.json", tr["split_sha256"])
    train_rows = []
    for e in tr["episodes"]:
        raw = fetch(tr["repository"], tr["ref"], e["inputs"], e["inputs_sha256"])
        fetch(tr["repository"], tr["ref"], f"labels/{e['episode_id']}.json", e["label_sha256"])
        train_rows.append({**extract_features(raw, rec["cutoff_s"]), "assisted": e["assisted"]})
    refit = models.fit(rec["model"]["name"], train_rows)
    if refit != rec["model"]["params"] or models.model_hash(refit) != rec["model"]["sha256"]:
        raise IntegrityError("refitting on the recorded training inputs gives different parameters")

    labels_by_id = {l["episode_id"]: l for l in ev["labels"]}
    preds, labels = [], []
    for inp in ev["inputs"]:
        raw = fetch(ev["dataset"], version, inp["path"], inp["sha256"])
        feats = extract_features(raw, rec["cutoff_s"])
        preds.append({"episode_id": inp["episode_id"],
                      "predicted": fx.ASSISTED if models.predict(refit, feats) else fx.AUTONOMOUS})
        lab = labels_by_id[inp["episode_id"]]
        labels.append({"episode_id": lab["episode_id"],
                       "label": json.loads(fetch(ev["dataset"], version, lab["path"], lab["sha256"]))["label"]})
    result = score(preds, labels, ev["episode_ids"])
    recorded = {p["episode_id"]: p["predicted"] for p in rec["predictions"]}
    if {p["episode_id"]: p["predicted"] for p in preds} != recorded:
        raise IntegrityError("replayed predictions differ from the recorded ones")
    if result["correct"] != rec["result"]["correct"]:
        raise IntegrityError("replayed score differs from the recorded one")
    return {"run_id": run_id, "dataset": ev["dataset"], "version": version,
            "source_commits": ev["source_commits"], "training_ref": tr["ref"],
            "objects_fetched": sum(1 for p in target.rglob("*") if p.is_file()),
            "predictions_match": True, "params": refit,
            "correct": result["correct"], "total": result["total"], "accuracy": result["accuracy"]}


def release_manifest(cfg: Config, version: str) -> dict:
    """What a data supplier hands an authorized customer for one release."""
    ds = io_.get_dataset(cfg, cfg.dataset, version)
    if ds is None:
        raise IntegrityError(f"{cfg.dataset} has no {version}")
    items = _strip(io_.dataset_items(ds))
    split = io_.read(cfg, cfg.dataset, version, "splits/eval.json")
    label = json.loads(io_.read(cfg, cfg.dataset, version, FIX_PATH))
    return {
        "dataset": cfg.dataset, "version": version, "uri": f"lakefs://{cfg.dataset}/{version}/",
        "s3_gateway_uri": f"s3://{cfg.dataset}/{version}/",
        "items": len(items), "episodes": len(json.loads(split)["episodes"]),
        "source_commits": [{"repository": r, "commit": c}
                           for r, c in sorted({(i["repository"], i["commit"]) for i in items})],
        "eval_manifest_sha256": sha256_hex(split),
        f"{fx.FEATURED}_label": label["label"],
        "synthetic": True,
    }


def stack_versions(cfg: Config) -> dict:
    return _deps(cfg)
