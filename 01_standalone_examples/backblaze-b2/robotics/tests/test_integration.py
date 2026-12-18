"""Opt-in integration test against a real lakeFS Enterprise on Backblaze B2.

    docker compose exec -e ROBOTICS_INTEGRATION=1 jupyter-notebook \\
        python -m unittest robotics.tests.test_integration -v

It runs the CLI end to end twice, replays the inference runs in fresh processes,
runs `verify`, and executes the notebook to a temporary file (the committed
notebook is never modified). It reuses whatever already exists for the demo ID.

Cost: every object read through lakeFS is a B2 download (a "Class B"
transaction). A full pass uses several hundred of them, so on a B2 account with
the default free daily cap (2,500) do not run it in a loop.
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[2]

if os.environ.get("ROBOTICS_INTEGRATION") != "1":
    raise unittest.SkipTest("set ROBOTICS_INTEGRATION=1 to run against real lakeFS and B2")


def cli(*args, check=True):
    r = subprocess.run([sys.executable, "-m", "robotics", *args], cwd=HERE, capture_output=True, text=True,
                       timeout=1800)
    if check and r.returncode != 0:
        raise AssertionError(f"robotics {' '.join(args)} failed:\n{r.stderr[-2000:]}")
    return r


class IntegrationTests(unittest.TestCase):
    def test_1_preflight(self):
        cli("preflight")

    def test_2_run_twice_is_idempotent(self):
        first = json.loads(cli("run").stdout)
        second = json.loads(cli("run").stdout)
        cells = {k: v["correct"] for k, v in second["scene5"]["cells"].items()}
        self.assertEqual(cells, {"A/v1": 16, "A/v2": 17, "B/v1": 17, "B/v2": 18})
        self.assertEqual(second["scene1"]["uploaded"], 0)
        self.assertEqual(second["scene1"]["c1"], first["scene1"]["c1"])
        self.assertEqual(second["scene4_publish"]["dataset_status"], "reused")
        self.assertEqual([v["id"] for v in second["scene4_publish"]["versions"]], ["v2", "v1"])

    def test_3_replay_each_run_in_a_fresh_process(self):
        runs = json.loads(cli("runs").stdout)
        self.assertGreaterEqual(len(runs), 4)
        for run in [r for r in runs if r["predictions_source"] == "inference"]:
            r = json.loads(cli("replay", "--run-id", run["run_id"]).stdout)
            self.assertTrue(r["predictions_match"])
            self.assertEqual(f"{r['correct']}/{r['total']}", run["score"])

    def test_4_unknown_run_fails_visibly(self):
        r = cli("replay", "--run-id", "a-v1-0000000000", check=False)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("no run registered", r.stderr)

    def test_5_verify(self):
        report = json.loads(cli("verify").stdout)
        self.assertTrue(report["ok"], json.dumps(report, indent=2))

    def test_6_notebook_executes(self):
        with tempfile.TemporaryDirectory() as out:
            r = subprocess.run(["jupyter", "nbconvert", "--to", "notebook", "--execute",
                                "--ExecutePreprocessor.timeout=900", "--output-dir", out,
                                "--output", "executed.ipynb", "Robotics on Backblaze B2.ipynb"],
                               cwd=HERE, capture_output=True, text=True, timeout=1800)
            self.assertEqual(r.returncode, 0, r.stderr[-3000:])
            nb = json.loads((Path(out) / "executed.ipynb").read_text())
            errors = [o for c in nb["cells"] for o in c.get("outputs", []) if o.get("output_type") == "error"]
            self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
