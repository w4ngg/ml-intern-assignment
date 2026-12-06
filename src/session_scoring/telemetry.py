"""Bounded, best-effort telemetry; durable outcome counts always come from SQLite."""

from __future__ import annotations

import json
import os
from pathlib import Path
import queue
import sys
import threading
import time

from .contracts import utc_now


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


class Telemetry:
    def __init__(self, service, output_dir):
        self.service, self.output_dir = service, Path(output_dir)
        self.queue = queue.Queue(maxsize=8192)
        self.thread = threading.Thread(target=self._write, daemon=True)
        self.thread.start()

    def emit(self, stage, **fields):
        record = {"timestamp": utc_now(), "service": self.service, "stage": stage, **fields}
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            print('{"telemetry":"buffer_full"}', file=sys.stderr)

    def _write(self):
        while True:
            record = self.queue.get()
            try:
                if record is None:
                    return
                encoded = (json.dumps(record, allow_nan=False) + "\n").encode()
                os.write(sys.stdout.fileno(), encoded)
                run_id = record.get("run_id")
                if run_id:
                    directory = self.output_dir / run_id
                    directory.mkdir(parents=True, exist_ok=True)
                    fd = os.open(directory / "telemetry.jsonl", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                    try:
                        os.write(fd, encoded)
                    finally:
                        os.close(fd)
            except (OSError, ValueError, TypeError) as exc:
                print(f"Telemetry write failed: {exc}", file=sys.stderr)
            finally:
                self.queue.task_done()

    def close(self):
        try:
            self.queue.put(None, timeout=2)
            self.thread.join(timeout=3)
        except queue.Full:
            pass


def elapsed(start):
    return (time.monotonic() - start) * 1000


def fault_hook(settings, stage, row):
    """Crash once at a durable boundary, enabled only for explicit fault tests."""
    if os.getenv("ENABLE_TEST_HOOKS") != "1":
        return
    if os.getenv("TEST_CRASH_STAGE") == stage and str(row) == os.getenv("TEST_CRASH_SOURCE_ROW", "1"):
        marker = settings.state_dir / f"test-crashed-{stage}-{row}"
        try:
            fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            return
        os.close(fd)
        os._exit(71)
