"""Fixed-schema, stateless features from one sensor_payload JSON object.

Parsing does not fit a model, impute statistics or use labels/account history.
"""

from __future__ import annotations

import json
import math

from .config import InputLimits


SENSORS = ("accel", "baro", "grav", "gyro", "light", "mag", "prox", "rot")
STAT_FIELDS = ("mean", "var", "n")
CORE_SENSOR_FEATURES = tuple(
    f"sensor_{sensor}_{field}"
    for sensor in SENSORS
    for field in ("present", *STAT_FIELDS)
)
AGGREGATE_SENSOR_FEATURES = ("sensor_count", "sensor_n_total")
SENSOR_FEATURES = CORE_SENSOR_FEATURES + AGGREGATE_SENSOR_FEATURES


def _stat_number(value, field):
    if value is None:
        return math.nan, "missing"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return math.nan, "invalid_type"
    try:
        value = float(value)
    except (ValueError, OverflowError):
        return math.nan, "overflow"
    if not math.isfinite(value):
        return math.nan, "nonfinite"
    if field == "var" and value < 0:
        return math.nan, "negative_variance"
    if field == "n" and (value < 0 or not value.is_integer()):
        return math.nan, "invalid_count"
    return value, None


def parse_sensor_payload(payload, max_bytes=None):
    """Return (34 numeric features, quality metadata) without mutating input.

    A sensor absent from a valid object has present=0 and missing statistics.
    For an unreadable payload even sensor presence is unknown, hence NaN.
    The aggregate count and n total refer to the eight known sensors only.
    """
    features = dict.fromkeys(SENSOR_FEATURES, math.nan)
    quality = {"status": "ok", "issue_codes": [], "unknown_sensors": []}
    if not isinstance(payload, str) or not payload.strip():
        quality["status"] = "missing_or_invalid_type"
        quality["issue_codes"].append("payload_not_nonempty_string")
        return features, quality
    if max_bytes is None:
        max_bytes = InputLimits.from_env().sensor_bytes
    if len(payload.encode("utf-8", errors="replace")) > max_bytes:
        quality.update(status="invalid_size", issue_codes=["payload_too_large"])
        return features, quality
    depth, quoted, escaped = 0, False, False
    for char in payload:
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in "[{":
            depth += 1
            if depth > 64:
                quality.update(status="invalid_depth", issue_codes=["payload_too_deep"])
                return features, quality
        elif char in "]}":
            depth -= 1
    try:
        obj = json.loads(payload)
    except (ValueError, RecursionError):
        quality["status"] = "invalid_json"
        quality["issue_codes"].append("json_parse_failed")
        return features, quality
    if not isinstance(obj, dict):
        quality["status"] = "invalid_root"
        quality["issue_codes"].append("payload_not_object")
        return features, quality

    quality["unknown_sensors"] = sorted(set(obj) - set(SENSORS))
    if quality["unknown_sensors"]:
        quality["issue_codes"].append("unknown_sensor")
    if not obj:
        quality["issue_codes"].append("empty_payload")
    n_values = []
    for sensor in SENSORS:
        prefix = f"sensor_{sensor}"
        present = sensor in obj
        features[f"{prefix}_present"] = float(present)
        if not present:
            continue
        stats = obj[sensor]
        if not isinstance(stats, dict):
            quality["issue_codes"].append(f"{sensor}:stats_not_object")
            n_values.append(math.nan)
            continue
        if set(stats) - set(STAT_FIELDS):
            quality["issue_codes"].append(f"{sensor}:unknown_stat")
        for field in STAT_FIELDS:
            value, error = _stat_number(stats.get(field), field)
            features[f"{prefix}_{field}"] = value
            if error:
                quality["issue_codes"].append(f"{sensor}.{field}:{error}")
        n = features[f"{prefix}_n"]
        n_values.append(n)
        if n == 0:
            features[f"{prefix}_mean"] = math.nan
            features[f"{prefix}_var"] = math.nan
            quality["issue_codes"].append(f"{sensor}:no_samples")
    features["sensor_count"] = sum(
        features[f"sensor_{sensor}_present"] for sensor in SENSORS
    )
    features["sensor_n_total"] = (
        sum(n_values) if all(math.isfinite(n) for n in n_values) else math.nan
    )
    if math.isinf(features["sensor_n_total"]):
        features["sensor_n_total"] = math.nan
        quality["issue_codes"].append("sensor_n_total:overflow")
    if quality["issue_codes"]:
        quality["status"] = "degraded"
    return features, quality


def build_sensor_features(payloads, max_bytes=None):
    """Parse a pandas Series, preserving index; quality is not a model feature."""
    import pandas as pd

    if max_bytes is None:
        max_bytes = InputLimits.from_env().sensor_bytes
    parsed = [parse_sensor_payload(value, max_bytes) for value in payloads]
    features = pd.DataFrame(
        [feature for feature, _ in parsed],
        index=payloads.index,
        columns=SENSOR_FEATURES,
        dtype=float,
    )
    quality = pd.DataFrame(
        [meta for _, meta in parsed], index=payloads.index,
        columns=["status", "issue_codes", "unknown_sensors"],
    )
    return features, quality
