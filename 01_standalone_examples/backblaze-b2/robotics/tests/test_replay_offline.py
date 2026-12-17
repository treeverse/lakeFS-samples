"""Offline tests of evaluation, run records and replay, against an in-memory stand-in for lakeFS.

Needs the lakefs and lakefs-enterprise-sdk packages importable (they are in the
Jupyter image); skipped otherwise.
"""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from robotics import demo
    from robotics import lakefs_io  # noqa: F401
except ImportError as e:  # pragma: no cover
    raise unittest.SkipTest(f"lakeFS SDKs not installed: {e}")

from robotics import config, fixture as fx
from robotics.util import IntegrityError

C1 = "1" * 64
C2 = "2" * 64


class FakeLake:
    """Source commits C1/C2 and Dataset versions v1/v2, as the demo publishes them."""

    def __init__(self, cfg):
        self.cfg = cfg
        files = fx.build_capture()
        fixed = json.loads(files["labels/E017.json"])
        fixed["label"] = fx.ASSISTED
        self.commits = {C1: files, C2: {**files, "labels/E017.json": json.dumps(fixed).encode()}}
        self.versions = {}          # filled in by the test, with the read patched in
        self.reads = []

    def read(self, cfg, repo, ref, path, cl=None, fresh=False):
        self.reads.append((repo, ref, path))
        if repo == cfg.dataset:
            item = next((i for i in self.versions[ref] if i["target"] == path), None)
            if item is None:
                raise KeyError(f"{path} is not in {ref}")
            return self.commits[item["commit"]][item["path"]]
        if ref not in self.commits:
            raise KeyError(f"unknown ref {ref}")
        return self.commits[ref][path]

    def get_dataset(self, cfg, name, ref=None):
        if ref not in self.versions:
            return None
        return SimpleNamespace(items=self.versions[ref])

    @staticmethod
    def dataset_items(ds):
        return [{**i, "status": "ok"} for i in ds.items]


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config.load({"ROBOTICS_WORK_DIR": self.tmp.name, "B2_BUCKET": "bucket"})
        self.lake = FakeLake(self.cfg)
        # release_items reads the evaluation manifest from C1
        with mock.patch.object(demo.io_, "read", self.lake.read):
            self.lake.versions = {"v1": demo.release_items(self.cfg, {}, C1),
                                  "v2": demo.release_items(self.cfg, {"labels/E017.json": C2}, C1)}
        patches = [mock.patch.object(demo.io_, "read", self.lake.read),
                   mock.patch.object(demo.io_, "get_dataset", self.lake.get_dataset),
                   mock.patch.object(demo.io_, "dataset_items", self.lake.dataset_items),
                   mock.patch.object(demo.io_, "server_version", lambda cfg: "test")]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self.tmp.cleanup)
        self.training = demo.load_training(self.cfg, C1)
        self.fitted = demo.fit_models(self.training)

    def run_for(self, model, version):
        ev = demo.evaluate(self.cfg, self.fitted[model], version)
        return demo.build_run(self.cfg, model, self.fitted[model], self.training, ev)

    def test_scores_through_the_dataset(self):
        got = {(m, v): self.run_for(m, v)["result"]["correct"] for m in ("A", "B") for v in ("v1", "v2")}
        self.assertEqual(got, {("A", "v1"): 16, ("A", "v2"): 17, ("B", "v1"): 17, ("B", "v2"): 18})

    def test_release_is_relative_and_omits_private_data(self):
        targets = [i["target"] for i in self.lake.versions["v1"]]
        self.assertEqual(len(targets), 62)
        self.assertEqual(len(set(targets)), 62)
        self.assertEqual(sum(t.endswith("frames.gif") for t in targets), 20)
        self.assertFalse([t for t in targets if t.startswith("private/") or "/T0" in t or "E021" in t
                          or t.endswith("telemetry.csv") or t.startswith("splits/train")])
        moved = [i["target"] for i in self.lake.versions["v2"] if i["commit"] != C1]
        self.assertEqual(moved, ["labels/E017.json"])

    def test_record_contents(self):
        run = self.run_for("A", "v1")
        for key in ("run_id", "model", "training", "evaluation", "predictions", "result", "code",
                    "dependencies", "seed", "cutoff_s", "scoring"):
            self.assertIn(key, run)
        self.assertEqual(run["evaluation"]["source_commits"], [C1])
        self.assertEqual(len(run["evaluation"]["inputs"]), 20)
        self.assertEqual(run["training"]["ref"], C1)
        self.assertEqual(run["run_id"], self.run_for("A", "v1")["run_id"])   # deterministic
        self.assertNotEqual(run["run_id"], self.run_for("A", "v2")["run_id"])

    def test_replay_reproduces(self):
        run = self.run_for("A", "v1")
        r = demo.replay_record(self.cfg, run)
        self.assertEqual((r["correct"], r["total"]), (16, 20))
        self.assertTrue(r["predictions_match"])

    def test_evaluation_and_replay_never_read_outcome_data(self):
        self.lake.reads.clear()
        demo.replay_record(self.cfg, self.run_for("B", "v2"))
        paths = [p for _, _, p in self.lake.reads]
        self.assertFalse([p for p in paths if p.startswith("private/") or p.endswith("telemetry.csv")
                          or p.endswith(".gif")])

    def test_replay_never_uses_latest_or_a_branch(self):
        demo.replay_record(self.cfg, self.run_for("A", "v1"))
        refs = {ref for _, ref, _ in self.lake.reads}
        self.assertTrue(refs <= {"v1", C1}, refs)

    def test_hash_mismatch_fails(self):
        run = self.run_for("A", "v1")
        bad = copy.deepcopy(run)
        bad["evaluation"]["inputs"][16]["sha256"] = "0" * 64
        with self.assertRaisesRegex(IntegrityError, "hash mismatch"):
            demo.replay_record(self.cfg, bad)
        bad = copy.deepcopy(run)
        bad["training"]["episodes"][0]["inputs_sha256"] = "0" * 64
        with self.assertRaisesRegex(IntegrityError, "hash mismatch"):
            demo.replay_record(self.cfg, bad)

    def test_changed_data_behind_a_version_fails(self):
        run = self.run_for("A", "v1")
        self.lake.commits[C1] = {**self.lake.commits[C1], "labels/E003.json": b'{"label": "assisted"}'}
        with self.assertRaisesRegex(IntegrityError, "hash mismatch"):
            demo.replay_record(self.cfg, run)

    def test_missing_version_fails(self):
        run = self.run_for("A", "v1")
        del self.lake.versions["v1"]
        with self.assertRaisesRegex(IntegrityError, "missing"):
            demo.replay_record(self.cfg, run)

    def test_repinned_version_fails(self):
        run = self.run_for("A", "v1")
        self.lake.versions["v1"] = self.lake.versions["v2"]
        with self.assertRaisesRegex(IntegrityError, "recorded commits"):
            demo.replay_record(self.cfg, run)

    def test_refuses_latest_and_short_refs(self):
        with self.assertRaises(ValueError):
            demo.evaluate(self.cfg, self.fitted["A"], "latest")
        run = self.run_for("A", "v1")
        bad = copy.deepcopy(run)
        bad["evaluation"]["version"] = "latest"
        with self.assertRaises(IntegrityError):
            demo.replay_record(self.cfg, bad)
        bad = copy.deepcopy(run)
        bad["training"]["ref"] = "main"
        with self.assertRaisesRegex(IntegrityError, "full commit"):
            demo.replay_record(self.cfg, bad)

    def test_tampered_prediction_record_fails(self):
        run = self.run_for("A", "v1")
        bad = copy.deepcopy(run)
        bad["predictions"][0]["predicted"] = fx.ASSISTED if bad["predictions"][0]["predicted"] != fx.ASSISTED \
            else fx.AUTONOMOUS
        with self.assertRaisesRegex(IntegrityError, "predictions differ"):
            demo.replay_record(self.cfg, bad)

    def test_replay_writes_only_inside_the_cache(self):
        demo.replay_record(self.cfg, self.run_for("A", "v1"))
        written = [p for p in Path(self.tmp.name).rglob("*") if p.is_file()]
        self.assertTrue(written)
        self.assertTrue(all(self.cfg.cache_dir in p.parents for p in written))


class ReadCacheTests(unittest.TestCase):
    """Only immutable refs read as the admin are cached; permission checks and replays are not."""

    def setUp(self):
        self.calls = []
        test = self

        class Obj:
            def __init__(self, key):
                self.key = key

            def reader(self, mode="rb", pre_sign=None):
                import io
                test.calls.append(self.key)
                return io.BytesIO(b"x")

        class Repo:
            def __init__(self, name, client=None):
                self.name = name

            def ref(self, ref):
                return SimpleNamespace(object=lambda path: Obj((self.name, ref, path)))

        p = mock.patch.object(lakefs_io.lakefs, "Repository", Repo)
        p.start()
        self.addCleanup(p.stop)
        self.addCleanup(lakefs_io.clear_read_cache)
        lakefs_io.clear_read_cache()
        self.cfg = config.load({})

    def test_immutable_refs_are_cached(self):
        for ref in (C1, "v1"):
            lakefs_io.read(self.cfg, "r", ref, "a")
            lakefs_io.read(self.cfg, "r", ref, "a")
        self.assertEqual(len(self.calls), 2)

    def test_branches_fresh_reads_and_other_principals_are_not(self):
        lakefs_io.read(self.cfg, "r", "main", "a")
        lakefs_io.read(self.cfg, "r", "main", "a")
        lakefs_io.read(self.cfg, "r", C1, "a", fresh=True)
        lakefs_io.read(self.cfg, "r", C1, "a", fresh=True)
        lakefs_io.read(self.cfg, "r", "v1", "a", cl=object())
        lakefs_io.read(self.cfg, "r", "v1", "a", cl=object())
        self.assertEqual(len(self.calls), 6)


class ConfigTests(unittest.TestCase):
    def test_reserved_prefixes(self):
        for bad in ("datasets", "backblaze-b2-demo", "backblaze-b2-demo-2", "Robotics", "a"):
            with self.assertRaises(ValueError):
                config.validate_demo_id(bad)
        self.assertEqual(config.validate_demo_id("robotics-b2-demo"), "robotics-b2-demo")

    def test_names_are_scoped(self):
        cfg = config.load({"ROBOTICS_DEMO_ID": "rb-test-01"})
        for name in (cfg.source_repo, cfg.results_repo, cfg.dataset, cfg.reader_user, cfg.reader_policy):
            self.assertTrue(name.startswith("rb-test-01-"))
        self.assertEqual(cfg.b2_prefix, "rb-test-01/")

    def test_bucket_redaction(self):
        self.assertEqual(config.redact_bucket("s3://my-bucket/x", "my-bucket"), "s3://my-…/x")


if __name__ == "__main__":
    unittest.main()
