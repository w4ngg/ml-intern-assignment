## 1. Model training

### Feature engineering

Each session is scored independently, using its own fields without account history.

- **`client_ua`:** Normalize casing and whitespace; extract `version_major`, `version_minor`, and `version_patch` instead of encoding full version strings. OS and channel already exist in `os_family` and `app_build_channel`, so I avoid duplicating them.
- **`granted_permissions`:** Split on `;`, normalize tokens, and create 10 multi-hot flags: several permissions can be active in one session.
- **`event_ts`:** Create six UTC cyclic features: `hour_sin`, `hour_cos` (24 hours), `hour_sin_2`, `hour_cos_2` (12 hours), and `week_sin`, `week_cos` (7 days). Cyclic encoding keeps nearby times close across midnight and the week boundary.
- **`sensor_payload`:** Parse a fixed schema of eight sensors: `accel`, `baro`, `grav`, `gyro`, `light`, `mag`, `prox`, and `rot`. Each produces `present`, `mean`, `var`, and `n`: 32 features in total. Add `sensor_count` and `sensor_n_total` to describe sensor availability and sample volume. All 15,368 training payloads are valid JSON.

An absent sensor has `present=0` and missing statistics; `var=0` remains valid. I avoid redundant coverage (`sensor_count/8`) and pooling statistics across sensors with unknown units. Unreadable payloads produce missing features and quality flags; unknown sensors do not expand the schema. See [sensor analysis](../notebooks/sensor_payload_analysis.ipynb) and the shared [parser](../src/session_scoring/sensor_features.py).

### Missing values and preprocessing

Observed `sensor_consistency` averages about 0.21 for suspicious sessions and 0.81 for normal sessions. I estimate missing values using `HistGradientBoostingRegressor`, fitted on observed training values and other numeric features, without `label`. Predictions are clipped to [0, 1].

`battery_level` and remaining missing numeric features use training medians. `sensor_consistency_missing` and `battery_level_missing` preserve missingness before imputation. Invalid timestamps and numeric fields become missing with quality flags.

Logistic Regression uses `StandardScaler` for numeric features. The three categorical columns use `OneHotEncoder(handle_unknown="ignore")`. All learned preprocessing is fitted within each training fold and reused during inference.

### Columns excluded from the classifier

`account_id` is used for splitting, `session_id` identifies outputs, and `label` is the target. The four raw columns become engineered features. The baseline retains `noise_a`, `noise_b`, and `noise_c`.

### Train, validation, and internal test

The stream contains accounts absent from training, so I split by `account_id` using `StratifiedGroupKFold` with seed 42:

1. Reserve the first fold of a five-fold split as internal test: 2,999 sessions from 27 accounts, approximately 20% of sessions.
2. Compare models using three-fold group cross-validation on the remaining 12,369 sessions from 113 accounts.
3. Evaluate the selected configuration on internal test, then refit the complete pipeline on all 15,368 sessions for the delivered artifact.

Accounts never overlap between training and validation/test. This evaluates unseen accounts, without separately measuring future temporal drift.

### Models and metrics

Logistic Regression provides a simple baseline with inspectable coefficients. Final parameters: `class_weight="balanced"`, `C=0.01`, L2 (`l1_ratio=0.0`), `solver="lbfgs"`, `max_iter=2000`, and `random_state=42`.

XGBoost uses `scale_pos_weight = N_negative / N_positive` from each training subset and the same imputation, without scaling. Mean development-fold Average Precision was **0.9053 for Logistic Regression** versus **0.5934 for XGBoost**, supporting the selected Logistic Regression configuration among those tested.

Average Precision selects the model because positives are rare and outputs are ranking scores. Class-1 precision and recall use a reference threshold of 0.5:

| Internal-test metric before full refit | Value |
| --- | ---: |
| Average Precision | 0.8863 |
| Precision, class 1 | 0.5045 |
| Recall, class 1 | 0.9339 |

Streaming emits the class-1 `predict_proba` score. Threshold 0.5 is a reporting reference, not an optimized business threshold; scores have not been calibrated as real-world risk probabilities.

**Evaluation limitation:** Full-dataset EDA and previous holdout evaluations mean this is not a completely blind test; results may be optimistic. Metrics are from before full refit. The delivered artifact contains the complete pipeline fitted on all training data and requires no retraining to serve.

Implementation and results: [training notebook](../notebooks/training.ipynb), [pipeline](../src/session_scoring/training_pipeline.py), and [evaluation report](../reports/evaluation.json).
