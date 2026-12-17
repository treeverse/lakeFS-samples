"""Offline tests: fixture, features, models and scoring. Standard library only."""

import json
import unittest

from robotics import features as fe
from robotics import fixture as fx
from robotics import models
from robotics.gif import decode_gif_frames
from robotics.scoring import ScoringError, score
from robotics.util import sha256_hex

FILES = fx.build_capture()


def eval_features():
    split = json.loads(FILES["splits/eval.json"])
    return split, {e["episode_id"]: fe.extract_features(FILES[e["inputs"]]) for e in split["episodes"]}


def training_rows():
    split = json.loads(FILES["splits/train.json"])
    return [{**fe.extract_features(FILES[e["inputs"]]),
             "assisted": json.loads(FILES[e["label"]])["label"] == fx.ASSISTED} for e in split["episodes"]]


def labels(version):
    return [{"episode_id": s.episode_id, "label": getattr(s, f"label_{version}")} for s in fx.evaluation_specs()]


def predictions(params, feats):
    return [{"episode_id": eid, "predicted": fx.ASSISTED if models.predict(params, f) else fx.AUTONOMOUS}
            for eid, f in feats.items()]


class FixtureTests(unittest.TestCase):
    def test_deterministic(self):
        again = fx.build_capture()
        self.assertEqual(fx.fixture_digest(FILES), fx.fixture_digest(again))
        self.assertEqual(FILES["episodes/E017/frames.gif"], again["episodes/E017/frames.gif"])

    def test_manifest_hashes_match_files(self):
        manifest = json.loads(FILES["manifests/sha256.json"])
        self.assertTrue(manifest["synthetic"])
        self.assertEqual(manifest["seed"], fx.SEED)
        for rel, sha in manifest["files"].items():
            self.assertEqual(sha256_hex(FILES[rel]), sha, rel)
        self.assertEqual(set(manifest["files"]) | {"manifests/sha256.json"}, set(FILES))

    def test_small_enough_for_a_laptop(self):
        self.assertLess(sum(map(len, FILES.values())), 2_000_000)

    def test_episode_counts_and_unique_ids(self):
        train = [s.episode_id for s in fx.training_specs()]
        ev = [s.episode_id for s in fx.evaluation_specs()]
        self.assertEqual(len(train), 24)
        self.assertEqual(ev, [f"E{i:03d}" for i in range(1, 21)])
        self.assertEqual(len(set(train + ev + ["E021"])), 45)
        self.assertFalse(set(train) & set(ev))
        self.assertNotIn("E021", ev)

    def test_distinct_raw_timestamps(self):
        starts, first_ts = set(), set()
        for s in fx.all_specs():
            ep = fx.build_episode(s)
            starts.add(ep.start)
            first_ts.add(FILES[f"episodes/{s.episode_id}/telemetry.csv"].decode().splitlines()[1].split(",")[0])
        self.assertEqual(len(starts), len(fx.all_specs()))
        self.assertEqual(len(first_ts), len(fx.all_specs()))

    def test_training_targets(self):
        for s in fx.training_specs():
            self.assertEqual(s.assisted, s.stall_s >= (2 if s.obstructed else 4), s)
        per_duration = {}
        for s in fx.training_specs():
            per_duration.setdefault(s.stall_s, []).append(s.obstructed)
        self.assertEqual({d: sorted(v) for d, v in per_duration.items()},
                         {d: [False, False, False, True] for d in range(1, 7)})

    def test_special_and_ordinary_evaluation_cases(self):
        specs = {s.episode_id: s for s in fx.evaluation_specs()}
        for eid, (stall, obs, v1, v2) in fx.SPECIAL_EVAL.items():
            s = specs[eid]
            self.assertEqual((s.stall_s, s.obstructed, s.label_v1, s.label_v2), (stall, obs, v1, v2))
        ordinary = [specs[e] for e in sorted(specs) if e not in fx.SPECIAL_EVAL]
        expected = fx.ORDINARY_EVAL * 2
        self.assertEqual([(s.stall_s, int(s.obstructed), int(s.assisted)) for s in ordinary], expected)
        changed = [e for e, s in specs.items() if s.label_v1 != s.label_v2]
        self.assertEqual(changed, ["E017"])

    def test_telemetry_derived_values_match_the_fixture(self):
        _, feats = eval_features()
        for s in fx.evaluation_specs() + fx.training_specs():
            f = fe.extract_features(FILES[f"episodes/{s.episode_id}/pre_cutoff.csv"])
            self.assertEqual(f, {"stall_seconds": float(s.stall_s), "obstructed": s.obstructed}, s.episode_id)

    def test_e017_takeover_is_after_the_cutoff(self):
        events = json.loads(FILES["private/operator-events/E017.json"])["events"]
        takeover = next(e for e in events if e["type"] == "takeover")
        self.assertGreater(takeover["t_s"], fx.CUTOFF_S)
        self.assertTrue(takeover["event_id"].startswith("OPS-"))
        self.assertEqual(json.loads(FILES["labels/E017.json"])["label"], fx.AUTONOMOUS)
        full = FILES["episodes/E017/telemetry.csv"].decode()
        self.assertIn(",teleop", full)

    def test_clips_decode(self):
        for e in ("E017", "E009"):
            w, h, frames = decode_gif_frames(FILES[f"episodes/{e}/frames.gif"])
            self.assertEqual((w, h, len(frames)), (fx.W, fx.H, int(fx.EPISODE_S * fx.GIF_FPS)))
            self.assertNotEqual(frames[0], frames[-1])

    def test_manifests_use_relative_paths(self):
        for name in ("splits/train.json", "splits/eval.json"):
            for e in json.loads(FILES[name])["episodes"]:
                for k in ("inputs", "label", "media"):
                    if k in e:
                        self.assertFalse(e[k].startswith("/") or "://" in e[k])
                        self.assertIn(e[k], FILES)


class LeakageTests(unittest.TestCase):
    def test_pre_cutoff_has_no_outcome_columns_or_late_rows(self):
        for s in fx.evaluation_specs():
            text = FILES[f"episodes/{s.episode_id}/pre_cutoff.csv"].decode()
            header = text.splitlines()[0].split(",")
            self.assertNotIn("mode", header)
            self.assertLess(max(float(line.split(",")[1]) for line in text.splitlines()[1:]), fx.CUTOFF_S)

    def test_rejects_rows_at_or_after_cutoff(self):
        full = FILES["episodes/E017/telemetry.csv"].decode()
        trimmed = "\n".join(",".join(r.split(",")[:7]) for r in full.splitlines()) + "\n"
        with self.assertRaises(fe.LeakageError):
            fe.extract_features(trimmed)

    def test_rejects_outcome_columns(self):
        with self.assertRaises(fe.LeakageError):
            fe.extract_features(FILES["episodes/E017/telemetry.csv"])

    def test_rejects_gaps_and_short_windows(self):
        with self.assertRaises(fe.TelemetryError):
            fe.extract_features(FILES["episodes/E021/pre_cutoff.csv"])
        lines = FILES["episodes/E001/pre_cutoff.csv"].decode().splitlines()
        with self.assertRaises(fe.TelemetryError):
            fe.extract_features("\n".join([lines[0]] + lines[-30:]) + "\n")

    def test_outcome_data_cannot_change_features(self):
        """Labels, operator events, full telemetry and clips are not inputs: changing them changes nothing."""
        _, before = eval_features()
        tampered = dict(FILES)
        for s in fx.evaluation_specs():
            tampered[f"labels/{s.episode_id}.json"] = b'{"label": "assisted"}'
            tampered[f"private/operator-events/{s.episode_id}.json"] = b"{}"
            tampered[f"episodes/{s.episode_id}/telemetry.csv"] = b""
            tampered[f"episodes/{s.episode_id}/frames.gif"] = b""
        split = json.loads(tampered["splits/eval.json"])
        after = {e["episode_id"]: fe.extract_features(tampered[e["inputs"]]) for e in split["episodes"]}
        self.assertEqual(before, after)

    def test_corrected_test_label_is_not_used_for_training(self):
        self.assertTrue(all(s.split == "train" for s in fx.training_specs()))
        rows = training_rows()
        self.assertEqual(len(rows), 24)


class ModelTests(unittest.TestCase):
    def test_fitted_thresholds(self):
        rows = training_rows()
        self.assertEqual(models.fit("A", rows), {"model": "A", "threshold": 4})
        self.assertEqual(models.fit("B", rows), {"model": "B", "threshold_clear": 4, "threshold_obstructed": 2})

    def test_ties_break_toward_the_smaller_threshold(self):
        self.assertEqual(models.fit_threshold([(1, False), (5, True)]), 2)

    def test_no_samples(self):
        with self.assertRaises(ValueError):
            models.fit_threshold([])

    def test_model_hash_is_stable(self):
        self.assertEqual(models.model_hash({"model": "A", "threshold": 4}),
                         models.model_hash({"threshold": 4, "model": "A"}))


class ScoringTests(unittest.TestCase):
    def setUp(self):
        rows = training_rows()
        self.params = {m: models.fit(m, rows) for m in ("A", "B")}
        self.split, self.feats = eval_features()
        self.ids = [e["episode_id"] for e in self.split["episodes"]]

    def cell(self, model, version):
        return score(predictions(self.params[model], self.feats), labels(version), self.ids)

    def test_matrix(self):
        got = {(m, v): self.cell(m, v)["correct"] for m in ("A", "B") for v in ("v1", "v2")}
        self.assertEqual(got, {("A", "v1"): 16, ("A", "v2"): 17, ("B", "v1"): 17, ("B", "v2"): 18})
        acc = {k: c / 20 for k, c in got.items()}
        self.assertAlmostEqual(acc[("B", "v2")] - acc[("A", "v1")], 0.10)
        self.assertAlmostEqual(acc[("A", "v2")] - acc[("A", "v1")], 0.05)
        self.assertAlmostEqual(acc[("B", "v2")] - acc[("A", "v2")], 0.05)
        self.assertAlmostEqual(acc[("B", "v1")] - acc[("A", "v1")], 0.05)
        self.assertAlmostEqual(acc[("B", "v2")] - acc[("B", "v1")], 0.05)

    def test_highlighted_episodes(self):
        a, b = predictions(self.params["A"], self.feats), predictions(self.params["B"], self.feats)
        pa = {p["episode_id"]: p["predicted"] for p in a}
        pb = {p["episode_id"]: p["predicted"] for p in b}
        self.assertEqual((pa["E017"], pb["E017"]), (fx.ASSISTED, fx.ASSISTED))
        self.assertEqual((pa["E009"], pb["E009"]), (fx.AUTONOMOUS, fx.ASSISTED))
        for v in ("v1", "v2"):
            truth = {l["episode_id"]: l["label"] for l in labels(v)}
            for eid in ("E006", "E014"):
                self.assertNotEqual(pa[eid], truth[eid])
                self.assertNotEqual(pb[eid], truth[eid])

    def test_reordered_predictions_score_the_same(self):
        p = predictions(self.params["A"], self.feats)
        self.assertEqual(score(list(reversed(p)), labels("v1"), self.ids)["correct"],
                         score(p, labels("v1"), self.ids)["correct"])

    def test_changed_labels_change_the_score(self):
        p = predictions(self.params["A"], self.feats)
        self.assertNotEqual(score(p, labels("v1"), self.ids)["correct"], score(p, labels("v2"), self.ids)["correct"])

    def test_rejects_duplicates_missing_and_extras(self):
        p = predictions(self.params["A"], self.feats)
        with self.assertRaises(ScoringError):
            score(p + [p[0]], labels("v1"), self.ids)
        with self.assertRaises(ScoringError):
            score(p[1:], labels("v1"), self.ids)
        with self.assertRaises(ScoringError):
            score(p + [{"episode_id": "E999", "predicted": fx.ASSISTED}], labels("v1"), self.ids)
        with self.assertRaises(ScoringError):
            score(p, labels("v1")[:-1], self.ids)
        with self.assertRaises(ScoringError):
            score(p, labels("v1"), self.ids + [self.ids[0]])

    def test_rejects_unknown_values(self):
        p = predictions(self.params["A"], self.feats)
        bad = [dict(l) for l in labels("v1")]
        bad[0]["label"] = "maybe"
        with self.assertRaises(ScoringError):
            score(p, bad, self.ids)


if __name__ == "__main__":
    unittest.main()
