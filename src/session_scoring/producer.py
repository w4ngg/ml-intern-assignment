"""Bounded CSV replay with confirms, a contiguous checkpoint and resumable runs."""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import contextmanager
import fcntl
import json
import signal
import sqlite3
import time

import aio_pika

from .broker import BROKER_ERRORS, backoff, open_broker
from .config import validate_run_id
from .contracts import ReplayClock, canonical, csv_records, envelope, file_hash
from .storage import ProducerState, run_progress
from .telemetry import Telemetry, elapsed, fault_hook


@contextmanager
def producer_lock(state_dir):
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / "producer.lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another producer owns this state volume") from exc
        yield


async def replay(settings, run_id, stop=None):
    validate_run_id(run_id)
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    log = Telemetry("producer", settings.output_dir)
    connection, channel = None, None
    state = None
    pending = deque()
    try:
        with producer_lock(settings.state_dir):
            checksum = file_hash(settings.stream_path)
            total = sum(1 for _ in csv_records(settings.stream_path))
            model_manifest = json.loads(settings.manifest_path.read_text())
            if file_hash(settings.model_path) != model_manifest["model_sha256"]:
                raise ValueError("Producer model artifact checksum mismatch")
            manifest = {"run_id": run_id, "source_sha256": checksum,
                        "model_sha256": model_manifest["model_sha256"], "total_records": total,
                        "replay_config": settings.replay_config(), "schema_version": 1}
            state = ProducerState(settings.state_dir)
            # Do not interleave benchmark runs on a shared queue/state volume.
            for old in state.db.execute("SELECT run_id FROM runs WHERE run_id<>?", (run_id,)):
                progress = run_progress(settings.state_dir, old[0])
                if not progress["producer_complete"] or progress["pending"]:
                    raise ValueError(f"Previous run {old[0]} must drain before a new run")
            current = state.start(manifest)
            if current["producer_complete"]:
                log.emit("already_complete", run_id=run_id)
                return

            async def broker():
                nonlocal connection, channel
                attempt = 0
                while not stop.is_set():
                    try:
                        if connection is None or connection.is_closed or channel is None or channel.is_closed:
                            if connection is not None:
                                await connection.close()
                            connection, channel, _ = await open_broker(settings)
                        return channel
                    except BROKER_ERRORS as exc:
                        log.emit("broker_retry", run_id=run_id, error=str(exc)[:200], attempt=attempt)
                        await backoff(attempt, stop)
                        attempt += 1
                raise asyncio.CancelledError

            # Serialize reconnects but allow concurrent publisher confirms.
            reconnect_lock = asyncio.Lock()

            async def publish(message, replay_lag_ms):
                attempt = 0
                while not stop.is_set():
                    started = time.monotonic()
                    try:
                        async with reconnect_lock:
                            ready = await broker()
                        await ready.default_exchange.publish(aio_pika.Message(
                            body=canonical(message), delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            message_id=message["event_id"], correlation_id=message["trace_id"],
                            headers={key: message[key] for key in ["run_id", "schema_version", "trace_id", "source_row",
                                     "source_sha256", "model_sha256", "payload_sha256", "ingested_at"]}),
                            routing_key=settings.mq_queue, mandatory=True, timeout=10)
                        confirm_ms = elapsed(started)
                        fault_hook(settings, "producer_after_confirm", message["source_row"])
                        checkpoint_start = time.monotonic()
                        state.confirm(message)
                        log.emit("published", run_id=run_id, event_id=message["event_id"],
                                 source_row=message["source_row"], trace_id=message["trace_id"],
                                 ingested_at=message["ingested_at"], model_version=model_manifest["model_version"],
                                 attempt_id=attempt, publish_confirm_ms=confirm_ms,
                                 producer_checkpoint_ms=elapsed(checkpoint_start), replay_lag_ms=replay_lag_ms)
                        return
                    except (*BROKER_ERRORS, sqlite3.OperationalError) as exc:
                        log.emit("publish_retry", run_id=run_id, event_id=message["event_id"], attempt_id=attempt, error=str(exc)[:200])
                        await backoff(attempt, stop)
                        attempt += 1
                raise asyncio.CancelledError

            clock = ReplayClock(settings, time.monotonic())
            for row, raw in csv_records(settings.stream_path):
                if row <= current["checkpoint"]:
                    continue
                if stop.is_set():
                    raise asyncio.CancelledError
                deadline, flags = clock.deadline(raw)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=max(0.000001, deadline - time.monotonic()))
                    raise asyncio.CancelledError
                except asyncio.TimeoutError:
                    pass
                message = envelope(raw, row, manifest)
                message["replay_flags"] = flags
                pending.append(asyncio.create_task(publish(message, max(0, time.monotonic() - deadline) * 1000)))
                await asyncio.sleep(0)
                if len(pending) >= settings.in_flight:
                    await pending.popleft()
            while pending:
                await pending.popleft()
            if file_hash(settings.stream_path) != checksum:
                raise ValueError("CSV source changed during replay")
            state.complete(run_id, total)
            log.emit("producer_complete", run_id=run_id, total_records=total)
    finally:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if connection is not None:
            await connection.close()
        if state is not None:
            state.close()
        log.close()
