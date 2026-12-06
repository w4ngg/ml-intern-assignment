"""Real RabbitMQ tests; run with INTEGRATION_TESTS=1 on the Compose network."""

import asyncio
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
import unittest

from session_scoring.broker import open_broker
from session_scoring.storage import read_outcomes, run_progress
from support import stream_fixture


@unittest.skipUnless(os.getenv("INTEGRATION_TESTS") == "1", "requires RabbitMQ; make test-integration")
class RabbitMQIntegration(unittest.TestCase):
    def setUp(self):
        self.fixture = stream_fixture(oversized="oversized" in self._testMethodName,
                                      queue_bytes=4096 if "backpressure" in self._testMethodName else 67108864)
        self.settings, self.manifest, self.records = self.fixture.__enter__()
        s = self.settings
        self.env = {**os.environ, "SESSION_SCORING_ROOT": str(s.root), "STATE_DIR": str(s.state_dir),
                    "OUTPUT_DIR": str(s.output_dir), "STREAM_PATH": str(s.stream_path),
                    "MQ_QUEUE": s.mq_queue, "QUEUE_MAX_BYTES": str(s.queue_bytes),
                    "REPLAY_MODE": "immediate", "ENABLE_TEST_HOOKS": "0"}
        self.processes, self.handles = [], []

    def tearDown(self):
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=35)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        async def cleanup():
            connection, _, queue = await open_broker(self.settings)
            try:
                await queue.delete(if_unused=False, if_empty=False)
            finally:
                await connection.close()
        asyncio.run(cleanup())
        for handle in self.handles:
            handle.close()
        self.fixture.__exit__(None, None, None)

    def spawn(self, command, **env):
        path = self.settings.state_dir / f"process-{len(self.processes)}.log"
        handle = path.open("w")
        self.handles.append(handle)
        process = subprocess.Popen([sys.executable, "-B", "-m", "session_scoring.cli", command,
                                    *(["--run-id", self.manifest["run_id"]] if command == "replay" else [])],
                                   env={**self.env, **env}, stdout=handle, stderr=subprocess.STDOUT)
        self.processes.append(process)
        return process

    def until(self, condition, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if condition():
                return
            time.sleep(.2)
        logs = "\n".join(path.read_text()[-6000:] for path in self.settings.state_dir.glob("process-*.log"))
        self.fail("Condition timed out.\n" + logs)

    def health(self):
        try:
            return json.loads((self.settings.state_dir / "worker_health.json").read_text()).get("state")
        except (OSError, ValueError):
            return None

    def assert_drained(self):
        self.until(lambda: run_progress(self.settings.state_dir, self.manifest["run_id"])["pending"] == 0)
        rows = read_outcomes(self.settings.state_dir, self.manifest["run_id"])
        self.assertEqual([r["status"] for r in rows], ["scored", "scored_degraded", "rejected", "scored"])
        self.assertEqual(len({r["event_id"] for r in rows}), 4)

    def test_real_broker_record_recovery_and_eof_worker_stays_alive(self):
        worker = self.spawn("worker")
        producer = self.spawn("replay")
        self.assertEqual(producer.wait(timeout=90), 0)
        self.assert_drained()
        self.assertIsNone(worker.poll())
        resumed = self.spawn("replay")
        self.assertEqual(resumed.wait(timeout=90), 0)
        self.assertEqual(len(read_outcomes(self.settings.state_dir, self.manifest["run_id"])), 4)

    def test_crash_before_commit_redelivers(self):
        self.crash_boundary("before_commit")

    def test_crash_after_commit_before_ack_deduplicates(self):
        self.crash_boundary("after_commit")

    def crash_boundary(self, stage):
        worker = self.spawn("worker", ENABLE_TEST_HOOKS="1", TEST_CRASH_STAGE=stage, TEST_CRASH_SOURCE_ROW="1")
        producer = self.spawn("replay")
        self.assertEqual(producer.wait(timeout=90), 0)
        self.assertEqual(worker.wait(timeout=90), 71)
        restarted = self.spawn("worker", ENABLE_TEST_HOOKS="1", TEST_CRASH_STAGE=stage, TEST_CRASH_SOURCE_ROW="1")
        self.assert_drained()
        self.assertIsNone(restarted.poll())

    def test_producer_crash_after_confirm_resumes_without_losing_input(self):
        self.spawn("worker")
        producer = self.spawn("replay", ENABLE_TEST_HOOKS="1", TEST_CRASH_STAGE="producer_after_confirm", TEST_CRASH_SOURCE_ROW="1")
        self.assertEqual(producer.wait(timeout=90), 71)
        resumed = self.spawn("replay")
        self.assertEqual(resumed.wait(timeout=90), 0)
        self.assert_drained()

    def test_missing_model_recovers_without_consuming_or_fake_scores(self):
        replacement = self.settings.state_dir / "replacement.joblib"
        worker = self.spawn("worker", MODEL_PATH=str(replacement))
        producer = self.spawn("replay")
        self.assertEqual(producer.wait(timeout=90), 0)
        self.until(lambda: self.health() == "BLOCKED_MODEL")
        self.assertIsNone(worker.poll())
        self.assertEqual(read_outcomes(self.settings.state_dir, self.manifest["run_id"]), [])
        shutil.copy2(self.settings.model_path, replacement)
        self.assert_drained()

    def test_sink_lock_recovers_without_rejecting_input(self):
        self.spawn("worker")
        self.until(lambda: self.health() == "READY")
        db = sqlite3.connect(self.settings.state_dir / "results.sqlite")
        try:
            db.execute("BEGIN EXCLUSIVE")
            producer = self.spawn("replay")
            self.assertEqual(producer.wait(timeout=90), 0)
            time.sleep(7)
        finally:
            db.rollback()
            db.close()
        self.assert_drained()

    def test_backpressure_rejects_new_publishes_then_drains_without_loss(self):
        producer = self.spawn("replay")
        self.until(lambda: 0 < run_progress(self.settings.state_dir, self.manifest["run_id"])["checkpoint"] < 4)
        self.assertIsNone(producer.poll())
        self.spawn("worker")
        self.assertEqual(producer.wait(timeout=90), 0)
        self.assert_drained()

    def test_oversized_message_quarantine_is_idempotent_across_producer_resume(self):
        self.spawn("worker")
        producer = self.spawn("replay", ENABLE_TEST_HOOKS="1", TEST_CRASH_STAGE="producer_after_confirm", TEST_CRASH_SOURCE_ROW="2")
        self.assertEqual(producer.wait(timeout=90), 71)
        resumed = self.spawn("replay")
        self.assertEqual(resumed.wait(timeout=90), 0)
        self.until(lambda: run_progress(self.settings.state_dir, self.manifest["run_id"])["pending"] == 0)
        rows = read_outcomes(self.settings.state_dir, self.manifest["run_id"])
        self.assertEqual([row["status"] for row in rows], ["scored", "rejected", "rejected", "scored"])
        self.assertEqual(rows[1]["error_code"], "MESSAGE_TOO_LARGE")


if __name__ == "__main__":
    unittest.main()
