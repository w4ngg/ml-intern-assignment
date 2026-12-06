"""Temporary datasets and state; assignment sources are never modified."""

from contextlib import contextmanager
import csv
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import uuid

from session_scoring.config import Settings
from session_scoring.contracts import canonical, envelope, file_hash, utc_now
from session_scoring.features import RAW_INPUT_COLUMNS
from session_scoring.storage import ProducerState


@contextmanager
def stream_fixture(oversized=False, **overrides):
    base = Settings.from_env()
    with tempfile.TemporaryDirectory(prefix="session-fixture-") as directory:
        directory = Path(directory)
        settings = replace(base, state_dir=directory / "state", output_dir=directory / "outputs",
                           stream_path=directory / "sessions.csv", mode="immediate",
                           mq_queue="test.sessions." + uuid.uuid4().hex, **overrides)
        smoke = json.loads((base.root / "artifacts/smoke_input.json").read_text())
        records = [dict(smoke, session_id=f"fixture-{i}") for i in range(4)]
        records[1]["sensor_payload"] = '{"accel":'
        if oversized:
            records[1]["client_ua"] = "x" * 1100000
        records[2]["session_id"] = ""
        with settings.stream_path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=RAW_INPUT_COLUMNS)
            writer.writeheader()
            writer.writerows(records)
        manifest = {"run_id": "fixture-" + uuid.uuid4().hex,
                    "source_sha256": file_hash(settings.stream_path),
                    "model_sha256": json.loads(settings.manifest_path.read_text())["model_sha256"],
                    "total_records": len(records), "replay_config": settings.replay_config(), "schema_version": 1}
        state = ProducerState(settings.state_dir)
        state.start(manifest)
        state.close()
        yield settings, manifest, records


def process_record(engine, manifest, raw, row):
    message = envelope(raw, row, manifest)
    return engine.process(canonical(message), {"run_id": manifest["run_id"]}, message["event_id"], utc_now())
