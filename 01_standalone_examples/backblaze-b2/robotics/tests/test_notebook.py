"""Structure checks for the committed notebooks (no execution, standard library only)."""

import json
import re
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[2]
ROBOTICS_NB = HERE / "Robotics on Backblaze B2.ipynb"
DOG_NB = HERE / "lakeFS on Backblaze B2.ipynb"


class NotebookStructureTests(unittest.TestCase):
    def setUp(self):
        self.nb = json.loads(ROBOTICS_NB.read_text())

    def test_valid_and_clean(self):
        self.assertEqual(self.nb["nbformat"], 4)
        for c in self.nb["cells"]:
            if c["cell_type"] == "code":
                self.assertEqual(c.get("outputs"), [], "committed notebook must not carry outputs")
                self.assertIsNone(c.get("execution_count"))

    def test_no_secrets_or_signed_urls(self):
        text = ROBOTICS_NB.read_text()
        for pattern in (r"X-Amz-Signature", r"K00[0-9][A-Za-z0-9+/]{20,}", r"\b00[0-9a-f]{22,}\b",
                        r"secret_access_key\"?\s*[:=]\s*\"[^\"]{8,}", r"\.token\b"):
            self.assertIsNone(re.search(pattern, text), pattern)

    def test_cells_stay_short(self):
        for c in self.nb["cells"]:
            if c["cell_type"] == "code":
                src = "".join(c["source"]).strip().splitlines()
                self.assertLessEqual(len(src), 8, src)

    def test_six_scenes_in_order(self):
        heads = [line for c in self.nb["cells"] if c["cell_type"] == "markdown"
                 for line in "".join(c["source"]).splitlines() if line.startswith("## Scene")]
        self.assertEqual([h.split("·")[0].strip() for h in heads], [f"## Scene {i}" for i in range(1, 7)])

    def test_discovery_question_and_synthetic_caveat(self):
        text = "".join("".join(c["source"]) for c in self.nb["cells"] if c["cell_type"] == "markdown")
        self.assertIn("Can you reopen the exact test set your last release passed", text)
        self.assertIn("synthetic", text.lower())

    def test_no_constants_for_scores(self):
        code = "".join("".join(c["source"]) for c in self.nb["cells"] if c["cell_type"] == "code")
        for literal in ("80%", "90%", "16/20", "18/20", "0.8", "0.9"):
            self.assertNotIn(literal, code)

    def test_dog_notebook_is_preserved(self):
        dog = json.loads(DOG_NB.read_text())
        text = "".join("".join(c["source"]) for c in dog["cells"])
        self.assertIn("chihuahua-images", text)
        self.assertIn("backblaze-b2-demo", text)


if __name__ == "__main__":
    unittest.main()
