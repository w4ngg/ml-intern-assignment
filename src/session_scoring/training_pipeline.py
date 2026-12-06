"""Model pipelines and learned transforms shared by notebooks and serving.

Feature parsing is implemented in features.py and re-exported here for callers
of the existing training API. All fitted state stays inside sklearn estimators.
"""

from __future__ import annotations

import numpy as np
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.utils.validation import check_is_fitted

from .features import (
    CATEGORICAL_COLUMNS, FEATURE_COLUMNS, MISSING_COLUMNS, NUMERIC_FEATURES,
    PERMISSIONS, RAW_INPUT_COLUMNS, RAW_NUMERIC_COLUMNS, TIME_COLUMNS,
    VERSION_COLUMNS, VERSION_PATTERN, SessionFeatureTransformer,
    build_session_features,
)


class SensorConsistencyImputer(TransformerMixin, BaseEstimator):
    """Learn sensor_consistency from observed training rows and fill missing rows.

    The classification label is ignored by this transformer's fit method. Other
    numeric predictors may contain NaN, which the regressor supports natively.
    """

    def __init__(self, random_state=42, max_iter=100, max_leaf_nodes=15):
        self.random_state = random_state
        self.max_iter = max_iter
        self.max_leaf_nodes = max_leaf_nodes

    def fit(self, X, y=None):
        known = X["sensor_consistency"].notna()
        if not known.any():
            raise ValueError("Training requires observed sensor_consistency values.")
        self.feature_names_in_ = np.asarray(X.columns, dtype=object)
        self.n_features_in_ = X.shape[1]
        self.predictor_columns_ = [
            column for column in NUMERIC_FEATURES
            if column not in ("sensor_consistency", "sensor_consistency_missing")
        ]
        self.regressor_ = HistGradientBoostingRegressor(
            max_iter=self.max_iter,
            max_leaf_nodes=self.max_leaf_nodes,
            early_stopping=False,
            random_state=self.random_state,
        )
        self.regressor_.fit(
            X.loc[known, self.predictor_columns_], X.loc[known, "sensor_consistency"]
        )
        self.observed_training_rows_ = int(known.sum())
        return self

    def transform(self, X):
        check_is_fitted(self, "regressor_")
        result = X.copy()
        missing = result["sensor_consistency"].isna()
        if missing.any():
            predictions = self.regressor_.predict(result.loc[missing, self.predictor_columns_])
            result.loc[missing, "sensor_consistency"] = np.clip(predictions, 0, 1)
        return result

    def get_feature_names_out(self, input_features=None):
        check_is_fitted(self)
        return self.feature_names_in_.copy()


def positive_class_weight(y):
    labels = np.asarray(y)
    if set(np.unique(labels)) != {0, 1}:
        raise ValueError("Both binary labels 0 and 1 are required in training.")
    return float(np.sum(labels == 0) / np.sum(labels == 1))


def make_training_pipeline(model_name, y_train, random_state=42):
    """Create a new raw-input pipeline using weights from this training subset."""
    positive_weight = positive_class_weight(y_train)
    if model_name == "logistic_regression":
        classifier = LogisticRegression(
            C=0.01, class_weight="balanced", l1_ratio=0.0,
            solver="lbfgs", max_iter=2000, random_state=random_state
        )
        scaling = StandardScaler()
    elif model_name == "xgboost":
        from xgboost import XGBClassifier

        classifier = XGBClassifier(
            n_estimators=200,
            max_depth=3,
            learning_rate=0.05,
            subsample=1.0,
            colsample_bytree=1.0,
            objective="binary:logistic",
            eval_metric="logloss",
            scale_pos_weight=positive_weight,
            tree_method="hist",
            n_jobs=1,
            random_state=random_state,
        )
        scaling = "passthrough"
    else:
        raise ValueError(f"Unsupported model {model_name!r}")

    numeric = Pipeline(
        [
            ("impute", SimpleImputer(strategy="median", keep_empty_features=True)),
            ("scale", scaling),
        ]
    )
    categorical = OneHotEncoder(handle_unknown="ignore", sparse_output=False)
    preprocess = ColumnTransformer(
        [
            ("numeric", numeric, list(NUMERIC_FEATURES)),
            ("categorical", categorical, list(CATEGORICAL_COLUMNS)),
        ],
        remainder="drop",
        verbose_feature_names_out=False,
    )
    return Pipeline(
        [
            ("features", SessionFeatureTransformer()),
            ("sensor_imputer", SensorConsistencyImputer(random_state=random_state)),
            ("preprocess", preprocess),
            ("classifier", classifier),
        ]
    )


def positive_scores(pipeline, raw):
    """Score the positive class explicitly, checking the serving output contract."""
    positive_positions = np.flatnonzero(np.asarray(pipeline.classes_) == 1)
    if len(positive_positions) != 1:
        raise ValueError("The fitted classifier must expose positive label 1.")
    scores = pipeline.predict_proba(raw)[:, positive_positions[0]]
    if scores.shape != (len(raw),):
        raise ValueError("The score output must contain one value per input row.")
    if not np.isfinite(scores).all() or not ((scores >= 0) & (scores <= 1)).all():
        raise ValueError("Risk scores must be finite and within [0, 1].")
    return scores
