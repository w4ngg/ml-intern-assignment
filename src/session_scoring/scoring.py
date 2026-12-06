"""Synchronous scoring and persistence, owned by the worker's executor thread."""

from __future__ import annotations

import base64
import hashlib
import importlib.metadata
import json
import math
import os
import pickle
import platform
import time

import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline

from .artifact import load_artifact
from .config import InputLimits, validate_run_id
from .contracts import InputError, ModelBlocked, decode_envelope, timestamp, utc_now
from .features import FEATURE_COLUMNS, RAW_INPUT_COLUMNS, build_session_features
from .storage import Results, producer_run
from .telemetry import elapsed, fault_hook


def prepare_raw(raw):
    if not isinstance(raw, dict):
        raise InputError("INVALID_RAW", "raw must be an object")
    session_id = raw.get("session_id")
    if not isinstance(session_id, str) or not session_id.strip():
        raise InputError("INVALID_SESSION_ID", "session_id must be a nonempty string")
    try:
        session_id.encode("utf-8")
    except UnicodeError as exc:
        raise InputError("INVALID_SESSION_ID", "session_id must be valid UTF-8") from exc
    return session_id.strip()


def transform_predict(pipeline, raw, limits):
    session_id = prepare_raw(raw)
    started = time.monotonic()
    features, quality = build_session_features(pd.DataFrame([raw]), limits)
    if list(features.columns) != list(FEATURE_COLUMNS):
        raise ModelBlocked("Engineered feature schema changed")
    transformed = features
    try:
        for _, step in pipeline.steps[1:-1]:
            transformed = step.transform(transformed)
        values = np.asarray(transformed)
        classifier = pipeline.named_steps["classifier"]
        if values.ndim != 2 or values.shape != (1, classifier.n_features_in_) or not np.isfinite(values).all():
            raise ModelBlocked("Preprocessed feature shape/finiteness contract failed")
        feature_ms = elapsed(started)
        started = time.monotonic()
        probabilities = classifier.predict_proba(transformed)
        positions = np.flatnonzero(np.asarray(classifier.classes_) == 1)
        if probabilities.shape != (1, len(classifier.classes_)) or len(positions) != 1:
            raise ModelBlocked("Classifier probability shape/classes contract failed")
        score = float(probabilities[0, positions[0]])
        if not math.isfinite(score) or not 0 <= score <= 1:
            raise ModelBlocked("Classifier returned an invalid risk score")
    except (ValueError, TypeError, OverflowError, FloatingPointError) as exc:
        raise ModelBlocked(f"Preprocessing/prediction failed: {exc}") from exc
    meta = quality.iloc[0]
    return {"session_id": session_id, "risk_score": score,
            "status": "scored_degraded" if meta["status"] == "degraded" else "scored",
            "quality_flags": meta["quality_flags"], "missing_fields": meta["missing_fields"]}, {
                "feature_transform_ms": feature_ms, "predict_ms": elapsed(started)}


class Engine:
    def __init__(self, settings):
        self.settings = settings
        try:
            self.pipeline, self.manifest = load_artifact(settings.model_path, settings.manifest_path, root=settings.root)
            m = self.manifest
            if (not isinstance(self.pipeline, Pipeline) or len(self.pipeline.steps) < 2
                    or self.pipeline.steps[0][0] != "features" or self.pipeline.steps[-1][0] != "classifier"):
                raise ValueError("Artifact must be a fitted raw-session sklearn Pipeline")
            classifier = self.pipeline.named_steps["classifier"]
            if not all(hasattr(classifier, name) for name in ["classes_", "n_features_in_", "predict_proba"]):
                raise ValueError("Artifact classifier is unfitted or has an incompatible interface")
            if m["feature_schema_version"] != "1" or m["engineered_feature_columns"] != list(FEATURE_COLUMNS) or m["raw_input_columns"] != list(RAW_INPUT_COLUMNS):
                raise ValueError("Artifact feature schema mismatch")
            if platform.python_version_tuple()[:2] != tuple(m["python_version"].split(".")[:2]):
                raise ValueError("Artifact requires the recorded Python major/minor")
            for name in ["numpy", "pandas", "scipy", "scikit-learn", "joblib"]:
                if importlib.metadata.version(name) != m["dependency_versions"][name]:
                    raise ValueError(f"Artifact dependency mismatch: {name}")
            smoke = json.loads((settings.root / "artifacts/smoke_input.json").read_text())
            # Validate the artifact reference independently of per-run field caps.
            # Stricter deployment caps should degrade records, not invalidate a
            # model that still handles missing fields correctly.
            result, _ = transform_predict(self.pipeline, smoke, InputLimits())
            if abs(result["risk_score"] - m["smoke_risk_score"]) > 1e-6:
                raise ValueError("Artifact smoke prediction changed")
        except (OSError, ValueError, KeyError, TypeError, ImportError, EOFError, pickle.UnpicklingError) as exc:
            raise ModelBlocked(str(exc)) from exc
        self.store = Results(settings.state_dir)
        self.model_sha256 = m["model_sha256"]
        self.runs = {}

    def process(self, body, headers, message_id, received_at):
        started = time.monotonic()
        headers = headers or {}
        try:
            message = decode_envelope(body, headers, message_id, self.settings.limits)
        except InputError as error:
            try:
                run_id = validate_run_id(headers.get("run_id"))
            except ValueError:
                run_id = "invalid_envelope"
            sha = hashlib.sha256(body).hexdigest()
            def checksum_header(name):
                value = headers.get(name)
                return value if isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value) else None
            declared_model = checksum_header("model_sha256")
            if declared_model and declared_model != self.model_sha256:
                raise ModelBlocked("Invalid body belongs to a different model run")
            row = headers.get("source_row")
            row = row if type(row) is int and 1 <= row <= 2**63 - 1 else None
            usable_id = isinstance(message_id, str) and bool(message_id.strip()) and message_id.isascii() and len(message_id) <= 128
            record = {"run_id": run_id, "event_id": message_id if usable_id else sha,
                      "source_row": row, "source_sha256": checksum_header("source_sha256"), "session_id": None,
                      "payload_sha256": checksum_header("payload_sha256") or sha, "model_sha256": self.model_sha256,
                      "ingested_at": headers.get("ingested_at") if timestamp(headers.get("ingested_at")) else None, "event_ts_raw": None,
                      "trace_id": headers.get("trace_id") if isinstance(headers.get("trace_id"), str) else None,
                      "body_sha256": sha, "body_preview_base64": base64.b64encode(body[:1024]).decode()}
            return self._persist(record, error, received_at, started, {})
        if message["model_sha256"] != self.model_sha256:
            raise ModelBlocked("Run model checksum differs from loaded artifact")
        old = self.store.existing(message)
        if old:
            return old, {"duplicate": True, "parse_validate_ms": elapsed(started)}
        record = {key: message.get(key) for key in ["run_id", "event_id", "source_row", "source_sha256",
                  "payload_sha256", "model_sha256", "ingested_at", "trace_id", "replay_flags"]}
        record.update(session_id=None, event_ts_raw=None)
        try:
            if message["run_id"] not in self.runs:
                try:
                    manifest = producer_run(self.settings.state_dir, message["run_id"])["manifest"]
                except ValueError as exc:
                    raise InputError("UNKNOWN_RUN", str(exc)) from exc
                self.store.register(manifest)
                self.runs[message["run_id"]] = manifest
            manifest = self.runs[message["run_id"]]
            if manifest["model_sha256"] != self.model_sha256 or manifest["replay_config"]["limits"] != self.settings.replay_config()["limits"]:
                raise ModelBlocked("Run artifact/limits differ from worker configuration")
            if message["source_sha256"] != manifest["source_sha256"] or message["source_row"] > manifest["total_records"]:
                raise InputError("RUN_SCHEMA_MISMATCH", "Message source does not match run manifest")
            record["session_id"] = prepare_raw(message["raw"])
            record["event_ts_raw"] = message["raw"].get("event_ts") if isinstance(message["raw"].get("event_ts"), str) else None
            metrics = {"parse_validate_ms": elapsed(started)}
            if os.getenv("ENABLE_TEST_HOOKS") == "1":
                delay = float(os.getenv("TEST_PROCESS_DELAY_MS", "0"))
                if delay > 0:
                    time.sleep(delay / 1000)
            result, timing = transform_predict(self.pipeline, message["raw"], self.settings.limits)
            record.update(result)
            metrics.update(timing)
        except InputError as error:
            return self._persist(record, error, received_at, started, {})
        return self._persist(record, None, received_at, started, metrics)

    def _persist(self, record, error, received_at, started, metrics):
        record.update(model_version=self.manifest["model_version"], received_at=received_at,
                      scored_at=utc_now() if error is None else None)
        if error:
            record.update(status="rejected", risk_score=None, quality_flags=[], missing_fields=[],
                          error_code=error.code, error_stage=error.stage, error_message=str(error)[:500])
        else:
            record.update(error_code=None, error_stage=None, error_message=None)
        fault_hook(self.settings, "before_commit", record.get("source_row"))
        persist_start = time.monotonic()
        saved, inserted = self.store.commit(record)
        persist_ms = elapsed(persist_start)
        commit_finished_at = utc_now()
        fault_hook(self.settings, "after_commit", record.get("source_row"))
        metrics.update(persist_ms=persist_ms, commit_finished_at=commit_finished_at,
                       duplicate=not inserted, worker_ms=elapsed(started))
        if record.get("ingested_at"):
            ingested = timestamp(record["ingested_at"])
            now = timestamp(commit_finished_at)
            received = timestamp(received_at)
            if ingested and now and received and now >= ingested and received >= ingested:
                metrics.update(end_to_end_ms=(now - ingested).total_seconds() * 1000,
                               delivery_delay_ms=(received - ingested).total_seconds() * 1000)
        return saved, metrics

    def close(self):
        self.store.close()
