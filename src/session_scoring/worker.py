"""Long-running manual-ACK consumer with model readiness and bounded recovery."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import platform
import resource
import signal
import sqlite3
import time

from .broker import BROKER_ERRORS, backoff, open_broker
from .contracts import IDConflict, ModelBlocked, utc_now
from .scoring import Engine
from .telemetry import Telemetry, atomic_json


class InfrastructureBlocked(RuntimeError):
    pass


async def run_worker(settings, stop=None):
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    log = Telemetry("worker", settings.output_dir)
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="scoring")
    health = {"state": "STARTING", "model_sha256": None, "error": None, "processed_attempts": 0, "duplicates": 0}
    connection, engine, queue = None, None, None

    def state(name, error=None):
        health.update(state=name, error=str(error)[:500] if error else None)
        log.emit("state", status=name, error=health["error"])

    async def heartbeat():
        while not stop.is_set():
            if queue is not None and connection is not None and not connection.is_closed:
                try:
                    await queue.declare(timeout=3)
                    health["queue_ready"] = queue.declaration_result.message_count
                except BROKER_ERRORS:
                    health["queue_ready"] = None
            usage = resource.getrusage(resource.RUSAGE_SELF)
            scale = 1024 * 1024 if platform.system() == "Darwin" else 1024
            snapshot = {**health, "heartbeat_at": utc_now(), "heartbeat_epoch": time.time(),
                        "pid": os.getpid(), "peak_ram_mib": usage.ru_maxrss / scale,
                        "cpu_seconds": usage.ru_utime + usage.ru_stime}
            try:
                atomic_json(settings.state_dir / "worker_health.json", snapshot)
            except OSError as exc:
                log.emit("health_write_error", error=str(exc)[:200])
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass

    async def sync_call(function, *args):
        future = loop.run_in_executor(executor, function, *args)
        stopping = asyncio.create_task(stop.wait())
        try:
            done, _ = await asyncio.wait([future, stopping], return_when=asyncio.FIRST_COMPLETED)
            if future in done:
                return await future
            # Complete the current transaction before ACK, within the grace period.
            return await asyncio.wait_for(asyncio.shield(future), timeout=30)
        finally:
            stopping.cancel()

    beat = asyncio.create_task(heartbeat())
    attempt = 0
    try:
        while not stop.is_set():
            try:
                if engine is None:
                    state("STARTING")
                    engine = await sync_call(Engine, settings)
                    health["model_sha256"] = engine.model_sha256
                connection, _, queue = await open_broker(settings)
                state("READY")
                attempt = 0
                async with queue.iterator(no_ack=False) as iterator:
                    while not stop.is_set():
                        taking = asyncio.create_task(iterator.__anext__())
                        stopping = asyncio.create_task(stop.wait())
                        try:
                            done, _ = await asyncio.wait([taking, stopping], return_when=asyncio.FIRST_COMPLETED)
                            if stopping in done:
                                taking.cancel()
                                await asyncio.gather(taking, return_exceptions=True)
                                break
                            message = await taking
                        except StopAsyncIteration as exc:
                            raise ConnectionError("Consumer channel closed") from exc
                        finally:
                            stopping.cancel()
                        received_at = utc_now()
                        for retry in range(5):
                            try:
                                result, metrics = await sync_call(engine.process, message.body, message.headers, message.message_id, received_at)
                                break
                            except (sqlite3.OperationalError, OSError) as exc:
                                state("BLOCKED_INFRA", exc)
                                if retry == 4 or stop.is_set():
                                    raise InfrastructureBlocked(str(exc)) from exc
                                await backoff(retry, stop)
                        health["processed_attempts"] += 1
                        health["duplicates"] += int(metrics.get("duplicate", False))
                        state_changed = health["state"] != "READY"
                        if state_changed:
                            state("READY")
                        log.emit("processed", run_id=result["run_id"], event_id=result["event_id"],
                                 source_row=result.get("source_row"), trace_id=result.get("trace_id"),
                                 attempt_id=health["processed_attempts"], model_version=result["model_version"],
                                 status=result["status"], **metrics)
                        await message.ack()
            except ModelBlocked as exc:
                state("BLOCKED_MODEL", exc)
                if engine is not None:
                    await loop.run_in_executor(executor, engine.close)
                    engine = None
            except (*BROKER_ERRORS, sqlite3.OperationalError, InfrastructureBlocked) as exc:
                state("BLOCKED_INFRA", exc)
            except IDConflict as exc:
                state("BLOCKED_CONFLICT", exc)
                # Operator intervention is required; keep the delivery unacknowledged.
                await stop.wait()
            finally:
                if connection is not None:
                    await connection.close()
                    connection = None
            if not stop.is_set():
                await backoff(attempt, stop)
                attempt += 1
    except Exception as exc:
        state("FAILED", exc)
        logging.exception("Unclassified worker failure; current message remains unacknowledged")
        raise
    finally:
        stop.set()
        await beat
        health.update(state="FAILED" if health["state"] == "FAILED" else "STOPPED",
                      heartbeat_at=utc_now(), heartbeat_epoch=time.time())
        try:
            atomic_json(settings.state_dir / "worker_health.json", health)
        except OSError:
            pass
        if engine is not None:
            await loop.run_in_executor(executor, engine.close)
        executor.shutdown(wait=False, cancel_futures=True)
        log.close()


def check_health(settings):
    value = json.loads((settings.state_dir / "worker_health.json").read_text())
    expected = json.loads(settings.manifest_path.read_text())["model_sha256"]
    if value["state"] != "READY" or time.time() - value["heartbeat_epoch"] > 30 or value["model_sha256"] != expected:
        raise RuntimeError(f"Worker is not ready: {value.get('state')}")
    return value
