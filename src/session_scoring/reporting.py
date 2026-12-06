"""Ordered exports, reconciliation, offline parity and measured run reports."""

from __future__ import annotations

import csv
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import sqlite3
import time

from .contracts import csv_records, file_hash, timestamp, utc_now
from .storage import connect, producer_run, read_outcomes, run_progress
from .telemetry import atomic_json


def wait_for_run(settings, run_id):
    deadline = time.monotonic() + settings.timeout
    while time.monotonic() < deadline:
        try:
            progress = run_progress(settings.state_dir, run_id)
            if progress["producer_complete"] and progress["pending"] == 0:
                return progress
        except (sqlite3.OperationalError, ValueError, FileNotFoundError):
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Run {run_id} did not drain in {settings.timeout}s")


def export_run(settings, run_id):
    directory = settings.output_dir / run_id
    directory.mkdir(parents=True, exist_ok=True)
    rows = read_outcomes(settings.state_dir, run_id)
    columns = ["session_id", "risk_score", "model_version", "status", "quality_flags", "source_row", "event_id"]
    destination = directory / "scores.csv"
    temporary = destination.with_suffix(".csv.tmp")
    with temporary.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            if row["status"] != "rejected":
                entry = {key: row.get(key) for key in columns}
                entry["quality_flags"] = json.dumps(entry["quality_flags"])
                writer.writerow(entry)
    temporary.replace(destination)
    destination = directory / "rejected.jsonl"
    temporary = destination.with_suffix(".jsonl.tmp")
    with temporary.open("w") as handle:
        for row in rows:
            if row["status"] == "rejected":
                handle.write(json.dumps(row, allow_nan=False) + "\n")
    temporary.replace(destination)
    return {"scores": sum(row["status"] != "rejected" for row in rows),
            "rejected": sum(row["status"] == "rejected" for row in rows)}


def percentile(values, fraction):
    values = sorted(values)
    if not values:
        return None
    position = (len(values) - 1) * fraction
    lower = int(position)
    return values[lower] + (values[min(lower + 1, len(values) - 1)] - values[lower]) * (position - lower)


def report_run(settings, run_id):
    progress = run_progress(settings.state_dir, run_id)
    run = producer_run(settings.state_dir, run_id)
    directory = settings.output_dir / run_id
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "telemetry.jsonl"
    events = []
    if path.exists():
        with path.open() as handle:
            for line in handle:
                try:
                    events.append(json.loads(line))
                except ValueError:
                    pass  # A process crash may leave a partial telemetry line.
    attempts = [e for e in events if e.get("stage") == "processed"]
    measured = [e for e in attempts if not e.get("duplicate")]
    warmup = 50 if len(measured) > 50 else 0
    steady = measured[warmup:]
    metrics = {}
    for key in ["parse_validate_ms", "feature_transform_ms", "predict_ms", "persist_ms", "worker_ms", "end_to_end_ms", "delivery_delay_ms", "publish_confirm_ms", "producer_checkpoint_ms", "replay_lag_ms"]:
        source = events if key in {"publish_confirm_ms", "producer_checkpoint_ms", "replay_lag_ms"} else steady
        values = [e[key] for e in source if isinstance(e.get(key), (int, float))]
        metrics[key] = {"samples": len(values), "p50": percentile(values, .5), "p95": percentile(values, .95), "p99": percentile(values, .99)}
    rows = read_outcomes(settings.state_dir, run_id)
    completed = {row["event_id"] for row in rows}
    db = connect(settings.state_dir / "producer_state.sqlite", readonly=True)
    try:
        admitted = list(db.execute("SELECT event_id,ingested_at FROM published WHERE run_id=?", (run_id,)))
    finally:
        db.close()
    now = timestamp(utc_now())
    ages = [(now - timestamp(row["ingested_at"])).total_seconds() * 1000 for row in admitted if row["event_id"] not in completed]
    start, end = timestamp(run["started_at"]), timestamp(run["completed_at"]) if run["completed_at"] else now
    publish_seconds = max((end - start).total_seconds(), 1e-9)
    if rows:
        first = min(timestamp(row["received_at"]) for row in rows)
        # The database timestamp is captured inside the transaction; use actual
        # post-commit telemetry when available for the processing time window.
        finished = [timestamp(e["commit_finished_at"]) for e in measured if e.get("commit_finished_at")]
        last = max(finished) if finished else max(timestamp(row["committed_at"]) for row in rows)
        process_seconds = max((last - first).total_seconds(), 1e-9)
    else:
        process_seconds = None
    try:
        health = json.loads((settings.state_dir / "worker_health.json").read_text())
    except (OSError, ValueError):
        health = {}
    runtime = {"python": platform.python_version(), "platform": platform.platform(),
               "architecture": platform.machine(), "sqlite": sqlite3.sqlite_version,
               "model_sha256": run["manifest"]["model_sha256"],
               "app_image": os.getenv("APP_IMAGE", "local"), "rabbitmq_image": os.getenv("RABBITMQ_IMAGE", "unknown"),
               "python_base_image": os.getenv("PYTHON_BASE_IMAGE", "local"),
               "dependencies": {p: importlib.metadata.version(p) for p in ["numpy", "pandas", "scipy", "scikit-learn", "joblib", "aio-pika"]},
               "worker_resource_snapshot": health,
               "cpu_quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip() if Path("/sys/fs/cgroup/cpu.max").exists() else None,
               "memory_limit": Path("/sys/fs/cgroup/memory.max").read_text().strip() if Path("/sys/fs/cgroup/memory.max").exists() else None}
    report = {**progress, "run_manifest": run["manifest"], "latency_ms": metrics,
              "measured_scoring_attempts": len(measured), "warmup_samples_excluded": warmup,
              "received_attempts_with_telemetry": len(attempts), "duplicate_deliveries_with_telemetry": sum(bool(e.get("duplicate")) for e in attempts),
              "retry_events_with_telemetry": sum(e.get("stage") in {"publish_retry", "broker_retry"} for e in events),
              "oldest_admitted_unfinished_age_ms": max(ages, default=0),
              "offered_rate_requested": run["manifest"]["replay_config"]["rate"] if run["manifest"]["replay_config"]["mode"] == "fixed" else None,
              "admitted_rate": len(admitted) / publish_seconds,
              "processed_rate": len(rows) / process_seconds if process_seconds else 0,
              "telemetry_note": "Timings are best effort; durable counts come from SQLite. Worker resource data is a heartbeat snapshot."}
    atomic_json(directory / "report.json", report)
    atomic_json(directory / "runtime.json", runtime)
    return report


def verify_run(settings, run_id, offline=False):
    progress = run_progress(settings.state_dir, run_id)
    if not progress["producer_complete"] or progress["pending"] != 0 or progress["rejected"]:
        raise ValueError(f"Run is incomplete or has rejected records: {progress}")
    rows = read_outcomes(settings.state_dir, run_id)
    sessions = [r["session_id"] for r in rows]
    if len(sessions) != len(set(sessions)) or any(not s for s in sessions):
        raise ValueError("Session IDs are missing or duplicated")
    if any(r["risk_score"] is None or not 0 <= r["risk_score"] <= 1 for r in rows):
        raise ValueError("Invalid risk score")
    manifest = producer_run(settings.state_dir, run_id)["manifest"]
    if manifest["source_sha256"] == "3174f7b50fad612fbb3a52da7bb48f5746154d9fd6e123631cda5b2e6f221483":
        if (progress["scored"], progress["scored_degraded"]) != (4422, 8):
            raise ValueError("Baseline must produce 4422 scored and 8 scored_degraded")
    result = {"status": "verified", **progress}
    if offline:
        import numpy as np
        import pandas as pd
        from .artifact import load_artifact
        from .training_pipeline import positive_scores
        if file_hash(settings.stream_path) != manifest["source_sha256"]:
            raise ValueError("Offline comparison source differs from the run")
        pipeline, _ = load_artifact(settings.model_path, settings.manifest_path, root=settings.root)
        raw = pd.DataFrame([r for _, r in csv_records(settings.stream_path)])
        expected = positive_scores(pipeline, raw)
        observed = np.asarray([r["risk_score"] for r in rows])
        maximum = float(np.max(np.abs(expected - observed))) if len(rows) else 0
        if maximum > 1e-6:
            raise ValueError(f"Offline/stream score difference: {maximum}")
        result["offline_max_abs_difference"] = maximum
    return result
