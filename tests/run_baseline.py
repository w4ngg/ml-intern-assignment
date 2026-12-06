"""Run the real producer/worker against a reachable RabbitMQ, with isolated state.

This is a validation harness, not a substitute for the documented Compose demo.
Usage: python tests/run_baseline.py --mode fixed --rate 100 --run-id validation-100
"""

import argparse
import csv
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from session_scoring.config import Settings
from session_scoring.reporting import export_run, report_run, verify_run, wait_for_run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="immediate")
    parser.add_argument("--rate", default="100")
    parser.add_argument("--run-id", default="baseline-validation")
    parser.add_argument("--records", type=int, help="Use a separate CSV fixture containing this many source records")
    args = parser.parse_args()
    base = Settings.from_env()
    settings = replace(base, state_dir=base.state_dir / args.run_id,
                       output_dir=base.output_dir / "validation")
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    if args.records:
        from itertools import islice
        from session_scoring.contracts import csv_records
        subset = [record for _, record in islice(csv_records(base.stream_path), args.records)]
        fixture_path = settings.state_dir / "input.csv"
        with fixture_path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(subset[0]))
            writer.writeheader()
            writer.writerows(subset)
        settings = replace(settings, stream_path=fixture_path)
    env = {**os.environ, "STATE_DIR": str(settings.state_dir), "OUTPUT_DIR": str(settings.output_dir),
           "REPLAY_MODE": args.mode, "REPLAY_RATE": args.rate, "STREAM_PATH": str(settings.stream_path),
           "MQ_QUEUE": "validation." + args.run_id, "ENABLE_TEST_HOOKS": "0"}
    worker_log = (settings.state_dir / "worker.log").open("w")
    producer_log = (settings.state_dir / "producer.log").open("w")
    worker = subprocess.Popen([sys.executable, "-B", "-m", "session_scoring.cli", "worker"], env=env, stdout=worker_log, stderr=subprocess.STDOUT)
    started = time.monotonic()
    try:
        deadline = started + 90
        ready = False
        while time.monotonic() < deadline:
            try:
                health = json.loads((settings.state_dir / "worker_health.json").read_text())
                if health["state"] == "READY":
                    ready = True
                    break
            except (OSError, ValueError):
                pass
            if worker.poll() is not None:
                raise RuntimeError((settings.state_dir / "worker.log").read_text()[-5000:])
            time.sleep(.2)
        if not ready:
            raise TimeoutError("Worker did not become ready")
        startup = time.monotonic() - started
        producer = subprocess.run([sys.executable, "-B", "-m", "session_scoring.cli", "replay", "--run-id", args.run_id],
                                  env=env, stdout=producer_log, stderr=subprocess.STDOUT, timeout=900)
        if producer.returncode:
            raise RuntimeError((settings.state_dir / "producer.log").read_text()[-5000:])
        wait_for_run(settings, args.run_id)
        export_run(settings, args.run_id)
        report = report_run(settings, args.run_id)
        parity = verify_run(settings, args.run_id, offline=True)
        print(json.dumps({"startup_seconds": startup, "verification": parity,
                          "processed_rate": report["processed_rate"], "latency_ms": report["latency_ms"]}, indent=2))
        if worker.poll() is not None:
            raise RuntimeError("Worker stopped at EOF")
    finally:
        worker.terminate()
        try:
            worker.wait(timeout=35)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()
        worker_log.close()
        producer_log.close()


if __name__ == "__main__":
    main()
