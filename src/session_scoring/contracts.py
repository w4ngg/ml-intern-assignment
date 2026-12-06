"""Canonical message encoding, input errors and replay scheduling."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import uuid

from .config import validate_run_id


class InputError(ValueError):
    def __init__(self, code, message, stage="parse_validate"):
        super().__init__(message)
        self.code, self.stage = code, stage


class ModelBlocked(RuntimeError):
    pass


class IDConflict(RuntimeError):
    pass


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        result = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return result.astimezone(timezone.utc) if result.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def file_hash(path):
    sha = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def event_id(source_sha256, row):
    return hashlib.sha256(f"{source_sha256}:{row}".encode()).hexdigest()


def csv_records(path):
    csv.field_size_limit(16 * 1024 * 1024)
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle, strict=True)
        if not reader.fieldnames or len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise ValueError("CSV needs a nonempty, unique header")
        if "session_id" not in reader.fieldnames:
            raise ValueError("CSV header must include session_id")
        for row_number, row in enumerate(reader, 1):
            if None in row:
                raise csv.Error(f"Extra CSV fields at source_row={row_number}")
            yield row_number, {key: value for key, value in row.items() if key != "label"}


def envelope(raw, row, manifest):
    return {"schema_version": 1, "run_id": manifest["run_id"],
            "event_id": event_id(manifest["source_sha256"], row), "source_row": row,
            "source_sha256": manifest["source_sha256"], "model_sha256": manifest["model_sha256"],
            "payload_sha256": digest(raw), "raw": raw, "ingested_at": utc_now(),
            "trace_id": uuid.uuid4().hex, "replay_flags": []}


def decode_envelope(body, headers, message_id, limits):
    if len(body) > limits.message_bytes:
        raise InputError("MESSAGE_TOO_LARGE", "Message exceeds MAX_MESSAGE_BYTES")
    try:
        value = json.loads(body)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise InputError("INVALID_JSON", str(exc)) from exc
    if not isinstance(value, dict):
        raise InputError("INVALID_ENVELOPE", "Envelope must be an object")
    if type(value.get("schema_version")) is not int or value["schema_version"] != 1:
        raise InputError("UNSUPPORTED_SCHEMA", "Envelope schema_version must be 1")
    try:
        validate_run_id(value.get("run_id"))
    except ValueError as exc:
        raise InputError("INVALID_ENVELOPE", str(exc)) from exc
    for key in ["event_id", "source_sha256", "model_sha256", "payload_sha256"]:
        item = value.get(key)
        if not isinstance(item, str) or len(item) != 64 or any(c not in "0123456789abcdef" for c in item):
            raise InputError("INVALID_ENVELOPE", f"Invalid {key}")
    row = value.get("source_row")
    if type(row) is not int or not 1 <= row <= 2**63 - 1 or value["event_id"] != event_id(value["source_sha256"], row):
        raise InputError("INVALID_ENVELOPE", "Invalid source row or event identity")
    if value["event_id"] != message_id or headers.get("run_id") != value["run_id"]:
        raise InputError("INVALID_ENVELOPE", "AMQP identity does not match body")
    if not isinstance(value.get("raw"), dict):
        raise InputError("INVALID_RAW", "raw must be an object")
    try:
        payload_hash = digest(value["raw"])
    except (ValueError, TypeError, RecursionError) as exc:
        raise InputError("INVALID_RAW", "Raw record cannot be canonicalized") from exc
    if payload_hash != value["payload_sha256"]:
        raise InputError("PAYLOAD_CHECKSUM", "Payload checksum mismatch")
    if timestamp(value.get("ingested_at")) is None:
        raise InputError("INVALID_ENVELOPE", "Invalid ingested_at")
    return value


class ReplayClock:
    def __init__(self, settings, start):
        self.settings, self.start = settings, start
        self.index, self.first_ts, self.previous_deadline = 0, None, start
        self.previous_ts = None

    def deadline(self, raw):
        s, flags = self.settings, []
        if s.mode == "fixed":
            target = self.start + self.index / s.rate
        elif s.mode == "burst":
            target = self.start + (self.index // s.burst_size) * s.burst_interval
        elif s.mode == "immediate":
            target = self.start
        else:
            current = timestamp(raw.get("event_ts"))
            if current is None:
                target = self.previous_deadline
                flags.append("missing_or_invalid_timestamp")
            else:
                if self.first_ts is None:
                    self.first_ts = current
                if self.previous_ts is not None and current < self.previous_ts:
                    flags.append("out_of_order_timestamp")
                target = max(self.previous_deadline, self.start + (current - self.first_ts).total_seconds() / s.speed)
                self.previous_ts = current
        self.index += 1
        self.previous_deadline = target
        return target, flags
