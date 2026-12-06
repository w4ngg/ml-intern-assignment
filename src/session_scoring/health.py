"""Lightweight readiness check without importing numpy, pandas or sklearn."""

import json
import time


def check_health(settings):
    value = json.loads((settings.state_dir / "worker_health.json").read_text())
    expected = json.loads(settings.manifest_path.read_text())["model_sha256"]
    if value["state"] != "READY" or time.time() - value["heartbeat_epoch"] > 30 or value["model_sha256"] != expected:
        raise RuntimeError(f"Worker is not ready: {value.get('state')}")
    return value
