"""Load the fitted pipeline and validate its model/source checksums and smoke score."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import joblib
import pandas as pd

from .config import project_path, project_root
from .training_pipeline import positive_scores


def load_artifact(
    model_path: str | Path = "artifacts/model.joblib",
    manifest_path: str | Path = "artifacts/manifest.json",
    *,
    root: str | Path | None = None,
):
    """Load a repository artifact with paths relative to its checkout root."""
    root = project_root() if root is None else Path(root)
    model_path = project_path(model_path, root)
    manifest = json.loads(project_path(manifest_path, root).read_text())
    if manifest["positive_label"] != 1:
        raise ValueError("The artifact must score positive label 1.")
    if hashlib.sha256(model_path.read_bytes()).hexdigest() != manifest["model_sha256"]:
        raise ValueError("Model checksum does not match artifacts/manifest.json.")
    for relative_path, expected in manifest["source_module_sha256"].items():
        actual = hashlib.sha256(project_path(relative_path, root).read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(f"Artifact source checksum does not match {relative_path}.")
    return joblib.load(model_path), manifest


def smoke_check(*, root: str | Path | None = None) -> dict:
    """Check that the committed model still produces its recorded reference score."""
    root = project_root() if root is None else Path(root)
    pipeline, manifest = load_artifact(root=root)
    raw = json.loads(project_path("artifacts/smoke_input.json", root).read_text())
    score = float(positive_scores(pipeline, pd.DataFrame([raw]))[0])
    if not math.isclose(score, manifest["smoke_risk_score"], rel_tol=0, abs_tol=1e-6):
        raise ValueError("Artifact smoke score changed.")
    return {"status": "ok", "model_version": manifest["model_version"], "risk_score": score}
