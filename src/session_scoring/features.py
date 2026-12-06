"""Stateless raw-session parsing shared by training and inference."""

from __future__ import annotations

import math
import re

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.utils.validation import check_is_fitted

from .sensor_features import SENSOR_FEATURES, build_sensor_features
from .config import InputLimits


RAW_NUMERIC_COLUMNS = (
    "handshake_ms", "retry_count", "sensor_consistency", "session_duration_s",
    "scan_duration_ms", "visible_network_count", "battery_level",
    "storage_free_ratio", "ram_used_ratio", "process_count", "step_ratio",
    "hour_of_day", "noise_a", "noise_b", "noise_c",
)
CATEGORICAL_COLUMNS = ("connection_type", "os_family", "app_build_channel")
RAW_INPUT_COLUMNS = (
    "session_id", "account_id", "event_ts", "sensor_payload",
    "granted_permissions", "client_ua", "handshake_ms", "retry_count",
    "sensor_consistency", "session_duration_s", "scan_duration_ms",
    "visible_network_count", "battery_level", "storage_free_ratio",
    "ram_used_ratio", "process_count", "step_ratio", "hour_of_day",
    *CATEGORICAL_COLUMNS, "noise_a", "noise_b", "noise_c",
)
PERMISSIONS = (
    "accounts", "camera", "contacts", "loc.coarse", "loc.fine", "net.state",
    "phone.state", "sms", "storage.read", "wifi.state",
)
VERSION_COLUMNS = ("version_major", "version_minor", "version_patch")
TIME_COLUMNS = (
    "hour_sin", "hour_cos", "hour_sin_2", "hour_cos_2", "week_sin", "week_cos",
)
MISSING_COLUMNS = ("sensor_consistency_missing", "battery_level_missing")
NUMERIC_FEATURES = (
    *RAW_NUMERIC_COLUMNS, *SENSOR_FEATURES, *VERSION_COLUMNS,
    *(f"perm_{permission}" for permission in PERMISSIONS),
    *TIME_COLUMNS, *MISSING_COLUMNS,
)
FEATURE_COLUMNS = (*NUMERIC_FEATURES, *CATEGORICAL_COLUMNS)
VERSION_PATTERN = r"gcapp[\s/-]*v?(\d+)\.(\d+)\.(\d+)(?![\d.])"


def _add_flags(destination, mask, flag):
    for position in np.flatnonzero(np.asarray(mask, dtype=bool)):
        destination[position].append(flag)


def _permission_set(value):
    if not isinstance(value, str):
        return frozenset()
    return frozenset(
        token.strip().lower() for token in value.split(";") if token.strip()
    )


KNOWN_CATEGORIES = {
    "connection_type": {"cellular", "ethernet", "unknown", "wifi"},
    "os_family": {"os_a", "os_b", "os_c"},
    "app_build_channel": {"beta", "internal", "stable"},
}


def _missing(value):
    return value is None or value is pd.NA or value is pd.NaT or (
        isinstance(value, (float, np.floating)) and math.isnan(value)
    ) or (isinstance(value, str) and not value.strip())


def _number(value, column):
    if _missing(value):
        return math.nan, True, None
    if isinstance(value, (bool, np.bool_)) or not isinstance(value, (str, int, float, np.number)):
        return math.nan, False, "type"
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return math.nan, False, "conversion"
    if not math.isfinite(result):
        return math.nan, False, "nonfinite"
    if column in {"handshake_ms", "session_duration_s", "scan_duration_ms"} and result < 0:
        return math.nan, False, "range"
    if column in {"retry_count", "visible_network_count", "process_count"} and (result < 0 or not result.is_integer()):
        return math.nan, False, "range"
    if column in {"battery_level", "sensor_consistency", "storage_free_ratio", "ram_used_ratio"} and not 0 <= result <= 1:
        return math.nan, False, "range"
    if column == "hour_of_day" and (not result.is_integer() or not 0 <= result <= 23):
        return math.nan, False, "range"
    return result, False, None


def build_session_features(raw, limits=None):
    """Recover fields independently, preserving the fitted feature schema.

    Domain checks follow STREAMING_SPEC section 7; missing battery and consistency
    are natural. Other unexpected missing/invalid fields produce degraded quality.
    No estimator is fitted, and the raw frame is never modified.
    """
    if not isinstance(raw, pd.DataFrame):
        raise TypeError("Pass a pandas DataFrame of raw sessions.")
    if not raw.columns.is_unique:
        raise ValueError("Input column names must be unique.")
    limits = limits or InputLimits.from_env()
    absent = sorted(set(RAW_INPUT_COLUMNS) - set(raw.columns))
    extra = sorted(set(raw.columns) - set(RAW_INPUT_COLUMNS) - {"label"})
    work = raw.reindex(columns=list(RAW_INPUT_COLUMNS))
    features = pd.DataFrame(index=raw.index)
    invalid_fields = [[] for _ in range(len(raw))]
    missing_fields = [[] for _ in range(len(raw))]
    for column in absent:
        if column not in {"session_id", "account_id"}:
            _add_flags(invalid_fields, np.ones(len(raw), dtype=bool), f"schema_missing_field:{column}")
    if extra:
        _add_flags(invalid_fields, np.ones(len(raw), dtype=bool), "schema_extra_fields")
    for column in RAW_NUMERIC_COLUMNS:
        parsed = [_number(value, column) for value in work[column]]
        features[column] = [item[0] for item in parsed]
        _add_flags(missing_fields, [item[1] for item in parsed], column)
        if column not in {"battery_level", "sensor_consistency"}:
            _add_flags(invalid_fields, [item[1] for item in parsed], f"{column}_missing")
        _add_flags(invalid_fields, [item[2] is not None for item in parsed], f"{column}_invalid")
        for pos, (_, _, reason) in enumerate(parsed):
            if reason:
                invalid_fields[pos].append(f"{column}:{reason}")
    for column in ("sensor_consistency", "battery_level"):
        features[f"{column}_missing"] = features[column].isna().astype(float)

    time_text = work["event_ts"].map(lambda x: x if isinstance(x, str) else None)
    times = pd.to_datetime(time_text, format="ISO8601", utc=True, errors="coerce")
    _add_flags(invalid_fields, times.isna(), "timestamp_invalid")
    hour = times.dt.hour + times.dt.minute / 60 + times.dt.second / 3600 + times.dt.microsecond / 3_600_000_000
    hour_angle = 2 * np.pi * hour / 24
    week_angle = 2 * np.pi * (times.dt.day_of_week + hour / 24) / 7
    for name, values in [
        ("hour_sin", np.sin(hour_angle)), ("hour_cos", np.cos(hour_angle)),
        ("hour_sin_2", np.sin(2 * hour_angle)), ("hour_cos_2", np.cos(2 * hour_angle)),
        ("week_sin", np.sin(week_angle)), ("week_cos", np.cos(week_angle)),
    ]:
        features[name] = values

    version_rows = []
    for pos, value in enumerate(work["client_ua"]):
        match = re.search(VERSION_PATTERN, value.lower().strip()) if isinstance(value, str) and len(value) <= limits.ua_chars else None
        versions = []
        for part in match.groups() if match else [None] * 3:
            try:
                number = float(part) if part is not None else math.nan
            except (ValueError, OverflowError):
                number = math.nan
            versions.append(number if math.isfinite(number) else math.nan)
        if any(math.isnan(v) for v in versions):
            invalid_fields[pos].append("client_ua_invalid")
        version_rows.append(versions)
    features[list(VERSION_COLUMNS)] = pd.DataFrame(version_rows, index=raw.index, columns=VERSION_COLUMNS)

    permission_sets = []
    for pos, value in enumerate(work["granted_permissions"]):
        valid = isinstance(value, str) and len(value) <= limits.permissions_chars
        values = _permission_set(value) if valid else frozenset()
        permission_sets.append(values)
        if not values:
            invalid_fields[pos].append("permissions_missing")
        if values - set(PERMISSIONS):
            invalid_fields[pos].append("permission_unknown")
    for permission in PERMISSIONS:
        features[f"perm_{permission}"] = [float(permission in values) for values in permission_sets]
    sensors, sensor_quality = build_sensor_features(work["sensor_payload"], limits.sensor_bytes)
    features = pd.concat([features, sensors], axis=1)
    for pos, meta in enumerate(sensor_quality.to_dict("records")):
        if meta["status"] != "ok":
            invalid_fields[pos].append("sensor_payload_invalid")
            invalid_fields[pos].extend(f"sensor:{issue}" for issue in meta["issue_codes"])
    for column in CATEGORICAL_COLUMNS:
        values = []
        for pos, value in enumerate(work[column]):
            if not isinstance(value, str) or not value.strip():
                value = "__missing__"
                missing_fields[pos].append(column)
                invalid_fields[pos].append(f"{column}_missing")
            else:
                value = value.lower().strip()
                if value not in KNOWN_CATEGORIES[column]:
                    invalid_fields[pos].append(f"{column}_unknown")
            values.append(value)
        features[column] = pd.Series(values, index=raw.index, dtype=object)
    _add_flags(missing_fields, work["account_id"].map(_missing), "account_id")
    features = features.loc[:, list(FEATURE_COLUMNS)]
    if np.isinf(features.loc[:, list(NUMERIC_FEATURES)].to_numpy(dtype=float)).any():
        raise ValueError("Feature contract violation: infinite numeric feature")
    quality = pd.DataFrame({
        "status": ["degraded" if flags else "ok" for flags in invalid_fields],
        "quality_flags": invalid_fields, "missing_fields": missing_fields,
    }, index=raw.index)
    return features, quality


class SessionFeatureTransformer(TransformerMixin, BaseEstimator):
    """Deterministic raw-session parsing with a fixed output feature schema."""

    def fit(self, X, y=None):
        build_session_features(X)
        self.feature_names_in_ = np.asarray(X.columns, dtype=object)
        self.n_features_in_ = X.shape[1]
        return self

    def transform(self, X):
        check_is_fitted(self)
        features, _ = build_session_features(X)
        return features

    def get_feature_names_out(self, input_features=None):
        check_is_fitted(self)
        return np.asarray(FEATURE_COLUMNS, dtype=object)
