"""Regression checks for moving fitted classes into an importable package."""

import json
import subprocess
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

from session_scoring.artifact import load_artifact, smoke_check
from session_scoring.config import project_root
from session_scoring.training_pipeline import positive_scores


class ArtifactTests(unittest.TestCase):
    def test_final_training_configuration_matches_manifest(self):
        pipeline, manifest = load_artifact()
        params = pipeline.named_steps["classifier"].get_params(deep=False)
        self.assertEqual(params["C"], 0.01)
        self.assertEqual(params["class_weight"], "balanced")
        self.assertEqual(params["l1_ratio"], 0.0)
        self.assertEqual(params["solver"], "lbfgs")
        self.assertEqual(manifest["classifier_params"], params)

    def test_committed_smoke_score(self):
        self.assertEqual(smoke_check()["status"], "ok")

    def test_load_in_fresh_process_outside_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            completed = subprocess.run(
                [sys.executable, "-B", "-m", "session_scoring.cli", "check"],
                cwd=directory, capture_output=True, text=True, check=True,
            )
        result = json.loads(completed.stdout)
        self.assertEqual(result["status"], "ok")

    def test_malformed_stream_fields_keep_finite_scores(self):
        pipeline, _ = load_artifact()
        raw = json.loads((project_root() / "artifacts/smoke_input.json").read_text())
        records = [raw.copy() for _ in range(4)]
        records[0]["sensor_payload"] = '{"accel":'
        records[1]["event_ts"] = ""
        records[2]["handshake_ms"] = "not-a-number"
        records[3]["os_family"] = "unseen_os"
        scores = positive_scores(pipeline, pd.DataFrame(records))
        self.assertTrue(np.isfinite(scores).all())
        self.assertTrue(((scores >= 0) & (scores <= 1)).all())


if __name__ == "__main__":
    unittest.main()
