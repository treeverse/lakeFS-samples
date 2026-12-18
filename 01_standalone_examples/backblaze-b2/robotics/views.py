"""Presenter views: one call per notebook step, so the cells stay short."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys

from . import demo
from . import display as d
from . import fixture as fx
from . import lakefs_io as lio
from . import mount as mnt


def preflight(cfg):
    checks = demo.preflight(cfg)
    d.show(d.table([{"check": c["check"], "result": d.ok(c["ok"], "ok", "failed"), "detail": c["detail"]}
                    for c in checks], raw={"result"}))
    if not all(c["ok"] for c in checks):
        raise RuntimeError("Fix the failed checks above before continuing")


def scene1(cfg, s1):
    d.show(d.kv({
        "C1": f"<code>{s1['c1']}</code> · " + d.link("open in lakeFS", s1["links"]["C1"]),
        "this run": d.esc(f"{s1['status']}: {s1['uploaded']} files uploaded, "
                          f"{s1['verified']['files']} verified against the SHA-256 manifest"),
        "fixture": d.esc(f"{s1['verified']['fixture_version']}, seed {s1['verified']['seed']}"),
        "local capture folder": d.ok(s1["capture_dir_cleared"], "cleared after ingest", "still present"),
    }, raw=True))


def where_the_bytes_are(cfg, s1):
    p = s1["b2_proof"]
    d.show("<b>One object, end to end</b>" + d.kv({
        "lakeFS path": f"<code>lakefs://{cfg.source_repo}/C1/{p['path']}</code>",
        "B2 endpoint": f"<code>{p['b2_endpoint']}</code>",
        "physical address (bucket redacted)": f"<code>{p['physical_address']}</code>",
        "bytes read from B2": f"{p['bytes']:,}",
        "SHA-256 matches manifest": d.ok(p["matches_manifest"]),
    }, raw=True)
        + "<b>In B2</b> (read-only listing of the repository's storage namespace)"
        + d.table([{"prefix": k, "objects": v["objects"], "bytes": f"{v['bytes']:,}"}
                   for k, v in s1["b2_inventory"]["groups"].items()])
        + "<b>In Postgres</b> (lakeFS metadata only: names and pointers, no object contents)"
        + d.kv({k.replace("_", " "): ", ".join(v) if isinstance(v, list) else v
                for k, v in s1["metadata_store"].items()})
        + "<b>Still in lakeFS after the local capture folder was cleared</b>"
        + d.table([{"path": k["path"], "bytes": f"{k['bytes']:,}", "SHA-256 matches": d.ok(k["sha256_matches"])}
                   for k in s1["kept_in_lakefs"]], raw={"SHA-256 matches"}))


def incident_clips(cfg, c1):
    clips = {e: lio.read(cfg, cfg.source_repo, c1, f"episodes/{e}/frames.gif") for e in (fx.FEATURED, fx.CONTRAST)}
    labels = {e: json.loads(lio.read(cfg, cfg.source_repo, c1, f"labels/{e}.json"))["label"] for e in clips}
    d.show(d.row(*[d.clip(clips[e], f"<b>{e}</b> · label at C1: <b>{labels[e]}</b>") for e in clips]))
    return clips


def scene2(cfg, s2):
    d.show(d.kv({
        "release": f"<code>{s2['uri']}</code> · " + d.link("open in lakeFS", s2["link"]),
        "this run": d.esc(f"{s2['status']}: {s2['items']} items, all pinned to C1 {s2['pinned_to'][:12]}"),
        "kinds of item": d.esc(", ".join(s2["included_kinds"])),
        "unresolved items": d.esc(s2["unresolved_items"] or "none"),
    }, raw=True))


def consumer(acc):
    d.show(d.table(acc["attempts"], ["who", "what", "uri", "outcome"],
                   highlight=lambda r: r["outcome"].startswith("denied")))


def open_one_clip(cfg):
    """Mount live when the mount profile is on; otherwise a clearly labelled SDK read."""
    ms = mnt.settings()
    everest = mnt.everest_available(ms["everest"])
    if everest:
        pairs, probe = mnt.targets(ms, versions=("v1",))
        with mnt.mounted(ms, pairs) as mounts:
            (_, m), = mounts.items()
            root = m["directory"]
            listing = sorted(os.listdir(root))
            n_episodes = len(os.listdir(f"{root}/episodes"))
            lazy = mnt.lazy_read(m, f"episodes/{fx.FEATURED}/frames.gif")
            with open(f"{root}/episodes/{fx.FEATURED}/pre_cutoff.csv", "rb") as f:   # an ordinary file read
                telemetry = f.read()
        how = (f"<b>lakeFS Mount</b> ({d.esc(everest)}, {m['protocol']}, read-only) of "
               f"<code>{d.esc(m['uri'])}</code> into an empty folder, unmounted again afterwards.")
        if not probe["supported"]:
            how += ("<br><small>This Mount build does not mount a Dataset version "
                    f"(<code>{d.esc(probe['error'][-80:])}</code>), so an authorized engineer mounts the source "
                    "commit behind v1 instead. The consumer's Dataset read is shown above.</small>")
        evidence = d.kv({"folder listing": d.esc(", ".join(listing)), "episodes visible": n_episodes,
                         "cache before opening the clip": f"{lazy['cache_bytes_before_open']:,} bytes",
                         "cache after opening it": f"{lazy['cache_bytes_after_open']:,} bytes",
                         "first read / second read": f"{lazy['cold_read_ms']} ms / {lazy['warm_read_ms']} ms"},
                        raw=True)
        gif = lazy["data"]
    else:
        sel = demo.fetch_selected(cfg, "v1", fx.FEATURED)
        telemetry = sel["files"][f"episodes/{fx.FEATURED}/pre_cutoff.csv"]
        gif = sel["files"][f"episodes/{fx.FEATURED}/frames.gif"]
        how = ("<b>SDK reader, not a mount.</b> lakeFS Mount is not enabled in this container, so the lakeFS "
               f"SDK fetched only the selected objects from <code>{sel['uri']}</code>.")
        evidence = (d.table([{"object": k, "bytes": f"{v:,}"} for k, v in sel["fetched"].items()])
                    + f"<small>{len(sel['fetched'])} of {sel['objects_in_release']} objects in the release "
                      "were fetched.</small>")
    feats = demo.extract_features(telemetry)
    d.show(f"<p>{how}</p>" + d.row(
        d.clip(gif, f"{fx.FEATURED} from the release"),
        d.timeline(telemetry, fx.CUTOFF_S, end_s=fx.CUTOFF_S + 0.5, width=480,
                   title=f"{fx.FEATURED} pre-cutoff telemetry: stall {feats['stall_seconds']} s, "
                         f"obstructed {feats['obstructed']}")) + evidence)


def scene3(cfg, s3):
    a = s3["run"]["record"]
    d.show(d.table([{"model": m, "fitted on": f"C1 {s3['training_ref'][:12]} (24 episodes)",
                     "parameters": json.dumps({k: v for k, v in p.items() if k != "model"})}
                    for m, p in s3["fitted"].items()])
           + d.kv({"model A on v1": f"<b>{a['result']['correct']}/{a['result']['total']} · "
                                    f"{round(100 * a['result']['accuracy'])}%</b>",
                   "test set": f"<code>{a['evaluation']['uri']}</code> · " + d.link("Dataset in lakeFS",
                                                                                     s3["dataset_link"]),
                   "run ID": f"<code>{a['run_id']}</code> · " + d.link("run record in lakeFS", s3["run_link"]),
                   "status": d.esc(s3["run"]["status"])}, raw=True))


def what_the_reviewer_saw(ev):
    d.show(d.row(d.clip(ev["clip"], f"{fx.FEATURED} · labelled <b>{ev['label_c1']['label']}</b> at C1"),
                 d.timeline(ev["telemetry"], fx.CUTOFF_S, title=f"{fx.FEATURED} full recording")))


def operator_record(ev):
    d.show(d.row(d.clip(ev["clip"], fx.FEATURED),
                 d.timeline(ev["telemetry"], fx.CUTOFF_S, events=ev["events"]["events"],
                            title=f"{fx.FEATURED} full recording + operator log"))
           + d.table(ev["events"]["events"], ["event_id", "type", "t_s", "ts", "operator", "reason"]))


def correction(s4):
    c = s4["reviewer_commit"]
    committer = d.esc(c["committer"])
    if c["committer"] == "everything-bagel":
        committer += " <small>(this sample's admin user)</small>"
    d.show(d.kv({
        "commit": f"<code>{c['id']}</code> · " + d.link("open in lakeFS", s4["link"]),
        "message": d.esc(c["message"]),
        "committer (authenticated lakeFS principal)": committer,
        "time": d.esc(c["creation_date"]),
        "parent": f"<code>{c['parents'][0]}</code> (C1)",
        "metadata": "<br>".join(f"<code>{d.esc(k)}</code>: {d.esc(v)}" for k, v in sorted(c["metadata"].items())),
    }, raw=True) + "<small><code>reviewer_asserted</code> is a claim written into the commit. It is separate "
                   "from the authenticated committer.</small>")


def before_merge(ins):
    d.show("<b>Object-level diff, C1 → correction</b> · " + d.link("compare in lakeFS", ins["compare_link"])
           + d.table(ins["object_diff"])
           + "<b>Field-level diff</b>" + d.label_diff(ins["before"], ins["after"])
           + "<b>Nobody else is affected yet</b>"
           + d.kv({"label on main": d.esc(ins["label_on_main"]), "label in Dataset v1": d.esc(ins["label_in_v1"]),
                   "label on the correction branch": d.esc(ins["label_on_branch"]),
                   "evaluation episode list unchanged": d.ok(ins["episode_lists_identical"])}, raw=True)
           + "<b>Raw footage and telemetry were not copied</b>"
           + d.table([{"path": u["path"], **{k.replace("_", " "): d.ok(u[k]) for k in u if k != "path"}}
                      for u in ins["unchanged"]],
                     raw={"same physical address", "same checksum", "same sha256"}))


def released_v2(cfg, s4b):
    d.show(d.kv({"C2 (main after merge)": f"<code>{s4b['c2']}</code>",
                 "reviewer's commit": f"<code>{s4b['reviewer_commit_id']}</code>",
                 "Dataset": d.esc(f"v2 {s4b['dataset_status']}") + " · " + d.link("open in lakeFS", s4b["link"]),
                 "items repinned to C2": d.esc(", ".join(i["target"] for i in s4b["repinned"]))}, raw=True)
           + "<b>Dataset versions</b>" + d.table(s4b["versions"])
           + "<b>The same path in both releases</b>"
           + d.label_diff(s4b["side_by_side"]["v1"], s4b["side_by_side"]["v2"],
                          left=f"lakefs://{cfg.dataset}/v1/labels/E017.json",
                          right=f"lakefs://{cfg.dataset}/v2/labels/E017.json"))


def mount_side_by_side(cfg):
    ms = mnt.settings()
    if not mnt.everest_available(ms["everest"]):
        print("lakeFS Mount is not enabled in this container; the Dataset reads above show the same comparison.")
        return
    pairs, _ = mnt.targets(ms, versions=("v1", "v2"), try_dataset=False)
    with mnt.mounted(ms, pairs) as mounts:
        side = {}
        for n, m in mounts.items():
            with open(f"{m['directory']}/labels/{fx.FEATURED}.json") as f:
                side[n] = json.load(f)["label"]
    d.show(d.table([{"mounted folder": f"{n.lower()}/  ←  {mounts[n]['uri']}",
                     f"labels/{fx.FEATURED}.json": v} for n, v in side.items()]))


def _cell(r):
    return {"run_id": r["run_id"], **r["result"]}


def first_two(a_v1, b_v2):
    d.show(d.matrix(None, partial={"A/v1": _cell(a_v1), "B/v2": _cell(b_v2)}))


def full_matrix(m):
    d.show(d.matrix(m) + d.table([{"comparison": k, "points": f"{v:+d}"} for k, v in m["deltas_points"].items()])
           + "<small>Every cell is a registered run. A/v2 and B/v1 reuse the saved predictions of A/v1 and B/v2 "
             "against the other label version, confirmed by an independent inference rerun. Same scoring code, "
             "same 20 episodes, same cutoff.</small>")


def two_episodes(cfg, c1, m, clips):
    rows = []
    for e in (fx.FEATURED, fx.CONTRAST):
        ops = json.loads(lio.read(cfg, cfg.source_repo, c1, f"private/operator-events/{e}.json"))["events"]
        rows.append({"episode": e, "stall s": m["features"][e]["stall_seconds"],
                     "obstructed": m["features"][e]["obstructed"],
                     "A predicts": m["per_episode"]["A/v1"][e]["predicted"],
                     "B predicts": m["per_episode"]["B/v2"][e]["predicted"],
                     "label v1": m["per_episode"]["A/v1"][e]["label"],
                     "label v2": m["per_episode"]["A/v2"][e]["label"],
                     "operator log": ", ".join(f"{o['type']} {o['event_id']} at {o['t_s']} s" for o in ops)
                                     or "no takeover"})
    d.show(d.table(rows) + d.row(*[d.clip(clips[e], e) for e in clips]))


def fresh_process(*args):
    """Run the CLI in a brand-new Python process."""
    r = subprocess.run([sys.executable, "-m", "robotics", *args], capture_output=True, text=True)
    if r.returncode == 0:
        return json.loads(r.stdout)
    return {"error": (r.stderr.strip().splitlines() or ["(no output)"])[-1]}


def replay_fresh(cfg, run_ids):
    if cfg.cache_dir.exists() and cfg.work_dir in cfg.cache_dir.parents:
        shutil.rmtree(cfg.cache_dir)                    # only the demo's disposable cache
    results = [fresh_process("replay", "--run-id", rid) for rid in run_ids]
    for r in results:
        if "error" in r:
            raise RuntimeError(r["error"])
    d.show(d.table([{"run": r["run_id"], "Dataset": f"{r['dataset']} {r['version']}",
                     "source commits": ", ".join(c[:12] for c in r["source_commits"]),
                     "objects fetched and hash-checked": r["objects_fetched"],
                     "predictions identical": d.ok(r["predictions_match"]),
                     "score": f"{r['correct']}/{r['total']} · {round(100 * r['accuracy'])}%"} for r in results],
                   raw={"predictions identical"}))
    return results


def replay_failures(cfg, a_v1):
    missing = fresh_process("replay", "--run-id", "a-v1-0000000000")
    tampered = json.loads(json.dumps(a_v1))
    idx = next(i for i, x in enumerate(tampered["evaluation"]["inputs"]) if x["episode_id"] == fx.FEATURED)
    tampered["evaluation"]["inputs"][idx]["sha256"] = "0" * 64      # pretend E017's input had changed
    try:
        demo.replay_record(cfg, tampered)
        tampered_result = "replayed (unexpected!)"
    except demo.IntegrityError as e:
        tampered_result = f"IntegrityError: {e}"
    d.show(d.table([
        {"case": "a run ID that was never registered", "result": missing.get("error", "replayed (unexpected!)")},
        {"case": f"a record whose {fx.FEATURED} input hash does not match lakeFS", "result": tampered_result}]))


def hand_off(cfg):
    manifests = {v: demo.release_manifest(cfg, v) for v in ("v1", "v2")}
    key, secret = lio.ensure_reader(cfg)
    customer = lio.client(cfg, key, secret)
    choices = []
    for chosen in ("v1", "v2", "v1"):
        path = f"labels/{fx.FEATURED}.json"
        lab = json.loads(lio.read(cfg, cfg.dataset, chosen, path, cl=customer))["label"]
        choices.append({"customer selects": chosen, "reads": f"lakefs://{cfg.dataset}/{chosen}/{path}",
                        "label": lab})
    d.show(d.row(*[f'<div class="card"><b>{v}</b><pre style="font-size:12px">'
                   f'{d.esc(json.dumps(mf, indent=2))}</pre></div>' for v, mf in manifests.items()])
           + d.table(choices))


def ending(cfg, c1, c2, m, clips):
    d.show(d.row(*[d.clip(clips[e], e, width=300) for e in clips], d.matrix(m))
           + d.kv({"C1 (capture)": f"<code>{c1}</code>", "C2 (correction merged)": f"<code>{c2}</code>",
                   "v1": f"<code>lakefs://{cfg.dataset}/v1/</code> → C1",
                   "v2": f"<code>lakefs://{cfg.dataset}/v2/</code> → C1, except labels/E017.json → C2",
                   "runs": ", ".join(f"<code>{c['run_id']}</code> {k}" for k, c in m["cells"].items())},
                  raw=True))


def staging(cfg):
    staging_dir = os.environ.get("ROBOTICS_STAGING_DIR")
    if not staging_dir:
        print("No staging directory supplied (ROBOTICS_STAGING_DIR is not set), so this optional step is skipped.")
        return
    from .staging import ingest_from_staging
    st = ingest_from_staging(cfg, staging_dir, os.environ.get("ROBOTICS_STAGING_LABEL", "operator-supplied"))
    d.show(d.kv({k: v for k, v in st.items() if k != "b2_proof"}) + d.kv(st["b2_proof"]))
