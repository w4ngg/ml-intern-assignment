"""Check the shared schema and distinction between absent and unreadable sensors."""

import json
import unittest

import pandas as pd

from session_scoring.config import project_root
from session_scoring.features import FEATURE_COLUMNS, build_session_features


class FeatureTests(unittest.TestCase):
    def test_missing_and_malformed_sensor_payload_keep_schema(self):
        raw = json.loads((project_root() / "artifacts/smoke_input.json").read_text())
        records = [raw.copy(), raw.copy()]
        records[0]["sensor_payload"] = '{"accel":{"mean":0,"var":0,"n":5}}'
        records[1]["sensor_payload"] = '{"accel":'
        features, quality = build_session_features(pd.DataFrame(records))
        self.assertEqual(list(features.columns), list(FEATURE_COLUMNS))
        self.assertEqual(features.loc[0, "sensor_accel_var"], 0)
        self.assertEqual(features.loc[0, "sensor_gyro_present"], 0)
        self.assertTrue(pd.isna(features.loc[0, "sensor_gyro_var"]))
        self.assertTrue(pd.isna(features.loc[1, "sensor_gyro_present"]))
        self.assertIn("sensor_payload_invalid", quality.loc[1, "quality_flags"])


if __name__ == "__main__":
    unittest.main()
