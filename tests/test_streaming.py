"""Input recovery, commit boundaries, checkpoint gaps and deterministic replay."""

from dataclasses import replace
import hashlib
import json
import math
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import joblib

from session_scoring.config import InputLimits, Settings, validate_run_id
from session_scoring.contracts import IDConflict, ModelBlocked, ReplayClock, canonical, envelope, utc_now
from session_scoring.features import RAW_NUMERIC_COLUMNS, build_session_features
from session_scoring.scoring import Engine, transform_predict
from session_scoring.sensor_features import parse_sensor_payload
from session_scoring.storage import ProducerState, read_outcomes
from support import process_record, stream_fixture


class StreamingContracts(unittest.TestCase):
    def test_non_model_artifact_is_blocked(self):
        with stream_fixture() as (settings, _, _):
            wrong = settings.state_dir / "wrong.joblib"
            joblib.dump({"not": "a fitted pipeline"}, wrong)
            manifest = json.loads(settings.manifest_path.read_text())
            manifest["model_sha256"] = hashlib.sha256(wrong.read_bytes()).hexdigest()
            manifest_path = settings.state_dir / "wrong-manifest.json"
            manifest_path.write_text(json.dumps(manifest))
            with self.assertRaises(ModelBlocked):
                Engine(replace(settings, model_path=wrong, manifest_path=manifest_path))

    def test_good_bad_rejected_good_and_idempotence(self):
        with stream_fixture() as (settings, manifest, records):
            engine = Engine(settings)
            try:
                statuses = [process_record(engine, manifest, raw, i)[0]["status"] for i, raw in enumerate(records, 1)]
                self.assertEqual(statuses, ["scored", "scored_degraded", "rejected", "scored"])
                with patch.object(engine.pipeline.named_steps["classifier"], "predict_proba", side_effect=AssertionError("duplicate must not score")):
                    _, metrics = process_record(engine, manifest, records[0], 1)
                    self.assertTrue(metrics["duplicate"])
                self.assertEqual(len(read_outcomes(settings.state_dir, manifest["run_id"])), 4)
            finally:
                engine.close()

    def test_conflicting_payload_keeps_previous_outcome(self):
        with stream_fixture() as (settings, manifest, records):
            engine = Engine(settings)
            try:
                first, _ = process_record(engine, manifest, records[0], 1)
                with self.assertRaises(IDConflict):
                    process_record(engine, manifest, dict(records[0], retry_count="999"), 1)
                self.assertEqual(read_outcomes(settings.state_dir, manifest["run_id"])[0], first)
            finally:
                engine.close()

    def test_all_numeric_fields_and_bad_types_recover_independently(self):
        with stream_fixture() as (settings, _, records):
            engine = Engine(settings)
            try:
                for column in RAW_NUMERIC_COLUMNS:
                    for invalid in ["not-a-number", float("inf"), True, {}, [], 10**400]:
                        with self.subTest(column=column, invalid_type=type(invalid).__name__):
                            raw = dict(records[0], **{column: invalid})
                            result, _ = transform_predict(engine.pipeline, raw, settings.limits)
                            self.assertEqual(result["status"], "scored_degraded")
                            self.assertIn(f"{column}_invalid", result["quality_flags"])
                            self.assertTrue(math.isfinite(result["risk_score"]))
            finally:
                engine.close()

    def test_domains_missing_keys_new_categories_and_many_missing_fields(self):
        with stream_fixture() as (settings, _, records):
            engine = Engine(settings)
            try:
                cases = {"handshake_ms": -1, "session_duration_s": -1, "scan_duration_ms": -1,
                         "retry_count": .5, "visible_network_count": -1, "process_count": .5,
                         "battery_level": 2, "sensor_consistency": -1, "storage_free_ratio": 2,
                         "ram_used_ratio": -1, "hour_of_day": 24}
                for column, value in cases.items():
                    with self.subTest(column=column):
                        features, _ = build_session_features(pd.DataFrame([dict(records[0], **{column: value})]))
                        self.assertTrue(pd.isna(features.loc[0, column]))
                natural = dict(records[0], sensor_consistency="", battery_level="")
                self.assertEqual(transform_predict(engine.pipeline, natural, settings.limits)[0]["status"], "scored")
                for raw in [{"session_id": "only-identity"}, dict(records[0], os_family="new_os"),
                            dict(records[0], client_ua="gcapp " + "9" * 400 + ".1.2"),
                            dict(records[0], granted_permissions=["camera"], sensor_payload={})]:
                    result, _ = transform_predict(engine.pipeline, raw, settings.limits)
                    self.assertEqual(result["status"], "scored_degraded")
                    self.assertTrue(math.isfinite(result["risk_score"]))
            finally:
                engine.close()

    def test_sensor_partial_stat_overflow_and_json_depth(self):
        features, quality = parse_sensor_payload('{"accel":{"mean":1,"var":-1,"n":5}}')
        self.assertEqual(features["sensor_accel_mean"], 1)
        self.assertTrue(math.isnan(features["sensor_accel_var"]))
        self.assertEqual(features["sensor_accel_present"], 1)
        payload = json.dumps({"accel": {"mean": 10**400, "var": 0, "n": 5}})
        features, quality = parse_sensor_payload(payload)
        self.assertTrue(math.isnan(features["sensor_accel_mean"]))
        self.assertEqual(features["sensor_accel_var"], 0)
        payload = json.dumps({name: {"mean": 1, "var": 1, "n": 1e308} for name in ["accel", "gyro"]})
        features, quality = parse_sensor_payload(payload)
        self.assertTrue(math.isnan(features["sensor_n_total"]))
        self.assertIn("sensor_n_total:overflow", quality["issue_codes"])
        for payload in ["[" * 80 + "0" + "]" * 80, "x" * 100]:
            features, quality = parse_sensor_payload(payload, max_bytes=64)
            self.assertTrue(math.isnan(features["sensor_accel_present"]))
        self.assertEqual(parse_sensor_payload("[" * 80 + "0" + "]" * 80)[1]["status"], "invalid_depth")

    def test_field_size_limits_degrade_records_without_blocking_artifact(self):
        limits = InputLimits(sensor_bytes=10, ua_chars=1, permissions_chars=1)
        with stream_fixture(limits=limits) as (settings, _, records):
            engine = Engine(settings)
            try:
                result, _ = transform_predict(engine.pipeline, records[0], limits)
                self.assertEqual(result["status"], "scored_degraded")
                self.assertTrue(math.isfinite(result["risk_score"]))
            finally:
                engine.close()

    def test_bad_envelope_body_size_and_metadata_are_quarantined(self):
        with stream_fixture(limits=InputLimits(message_bytes=256)) as (settings, manifest, records):
            engine = Engine(settings)
            try:
                for i, body in enumerate([b"not-json", b"x" * 257, b'{"schema_version":2}']):
                    result, _ = engine.process(body, {"run_id": manifest["run_id"], "trace_id": b"bytes"}, str(i), utc_now())
                    self.assertEqual(result["status"], "rejected")
                self.assertEqual(len(read_outcomes(settings.state_dir, manifest["run_id"])), 3)
            finally:
                engine.close()

    def test_bad_model_output_is_blocked_not_rejected(self):
        with stream_fixture() as (settings, manifest, records):
            engine = Engine(settings)
            try:
                with patch.object(engine.pipeline.named_steps["classifier"], "predict_proba", return_value=np.array([[np.nan, np.nan]])):
                    with self.assertRaises(ModelBlocked):
                        process_record(engine, manifest, records[0], 1)
                self.assertEqual(read_outcomes(settings.state_dir, manifest["run_id"]), [])
            finally:
                engine.close()

    def test_invalid_unicode_identity_is_rejected_and_next_record_scores(self):
        with stream_fixture() as (settings, manifest, records):
            engine = Engine(settings)
            try:
                bad, _ = process_record(engine, manifest, dict(records[0], session_id="\ud800"), 1)
                self.assertEqual(bad["error_code"], "INVALID_SESSION_ID")
                good, _ = process_record(engine, manifest, records[3], 4)
                self.assertEqual(good["status"], "scored")
            finally:
                engine.close()

    def test_checkpoint_does_not_cross_unconfirmed_gap(self):
        with stream_fixture() as (settings, manifest, records):
            state = ProducerState(settings.state_dir)
            try:
                self.assertEqual(state.confirm(envelope(records[1], 2, manifest)), 0)
                self.assertEqual(state.confirm(envelope(records[0], 1, manifest)), 2)
                with self.assertRaises(ValueError):
                    state.complete(manifest["run_id"], 4)
                self.assertEqual(state.start(manifest)["checkpoint"], 2)
                with self.assertRaises(ValueError):
                    state.start(dict(manifest, model_sha256="f" * 64))
            finally:
                state.close()

    def test_replay_deadlines_and_resume(self):
        settings = Settings.from_env()
        clock = ReplayClock(replace(settings, mode="fixed", rate=10), 100)
        self.assertEqual([clock.deadline({})[0] for _ in range(3)], [100, 100.1, 100.2])
        clock = ReplayClock(replace(settings, mode="timestamp", speed=10), 100)
        self.assertEqual(clock.deadline({"event_ts": "2026-01-01T00:00:00Z"})[0], 100)
        self.assertEqual(clock.deadline({"event_ts": "2026-01-01T00:01:00Z"})[0], 106)
        self.assertEqual(clock.deadline({"event_ts": ""})[0], 106)
        deadline, flags = clock.deadline({"event_ts": "2026-01-01T00:00:30Z"})
        self.assertEqual(deadline, 106)
        self.assertIn("out_of_order_timestamp", flags)
        resumed = ReplayClock(settings, 200)
        self.assertEqual(resumed.deadline({"event_ts": "2026-05-01T00:00:00Z"})[0], 200)
        for value in ["../escape", "", "a/b", "space name"]:
            with self.assertRaises(ValueError):
                validate_run_id(value)


if __name__ == "__main__":
    unittest.main()
