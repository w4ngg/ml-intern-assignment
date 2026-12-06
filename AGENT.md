## Operating rules
- ASSIGNMENT.md, sessions_train.csv, and stream_sessions.csv are read-only. Do not write to or modify these three files.

## Repository structure

The repository contains the streaming implementation organized below. Read README to run the pipeline with the supplied artifact; validation results and environment limitations are recorded in reports/STREAMING_VALIDATION.md. Training is presented in notebooks and is separate from streaming startup.

```text
ml-intern-assignment/
├── README.md                       # Run instructions, model, pipeline, and limitations
├── ASSIGNMENT.md                   # Original assignment, read-only
├── AGENT.md                        # Operating rules and repository organization
├── sessions_train.csv              # Original labelled data, read-only
├── stream_sessions.csv             # Original replay data, read-only
│
├── Makefile                        # Init, build, check, up, replay, wait, export, report, verify, test, down
├── Dockerfile                      # Python CPU image pinned by digest
├── compose.yaml                    # RabbitMQ, worker, producer; tools runs temporary CLI containers
├── pyproject.toml                  # session_scoring package installation
├── requirements.lock               # Pinned training/notebook dependencies
├── requirements-runtime.lock       # Dependencies for sklearn serving and the RabbitMQ client
├── .env.example                    # Example configuration and defaults
├── .gitignore
├── .dockerignore
│
├── src/
│   └── session_scoring/
│       ├── __init__.py
│       ├── config.py               # Read configuration from environment variables
│       ├── features.py             # Parse timestamps, permissions, UA, and numeric fields
│       ├── sensor_features.py      # Parse sensor_payload against a fixed schema
│       ├── training_pipeline.py    # Transformers and model pipeline
│       ├── artifact.py             # Load, validate manifest/checksum, and run smoke prediction
│       ├── producer.py             # Replay, publisher confirms, and contiguous checkpoints
│       ├── worker.py               # Consume, recover from errors, score, persist, then ACK
│       ├── storage.py              # SQLite checkpoints/outcomes and deduplication
│       ├── telemetry.py            # Nonblocking JSON logs and per-stage latency
│       ├── broker.py               # RabbitMQ connections and queue contract
│       ├── contracts.py            # Envelope, identity, CSV, and replay clock
│       ├── scoring.py              # Validate/transform/predict/persist in the worker thread
│       ├── reporting.py            # Wait, export, reconcile, check offline parity, and report
│       ├── health.py               # Lightweight readiness check without importing ML libraries
│       └── cli.py                  # Commands used by Makefile and containers
│
├── artifacts/
│   ├── model.joblib                # Fitted model and preprocessing
│   ├── manifest.json               # Version, checksum, schema, and runtime
│   └── smoke_input.json            # Small input for load and prediction checks
│
├── config/
│   └── rabbitmq.conf               # Broker settings, memory watermark, and port
│
├── notebooks/
│   ├── training.ipynb
│   ├── test.ipynb                  # Initial exploration notebook
│   ├── sensor_payload_analysis.ipynb
│   ├── sensor_metadata_analysis.ipynb
│   └── archive/                    # Historical notebooks missing supporting modules
│       ├── README.md
│       ├── event_ts_analysis.ipynb
│       └── event_ts_no_account_analysis.ipynb
│
├── docs/
│   ├── technical_docs.md           # Feature engineering, splits, and metrics
│   ├── STREAMING_SPEC.md           # Architecture, failure handling, and operations
│   ├── note.md                     # Exploration notes
│   └── PREREQUISITES.md            # Install and start Docker before running
│
├── reports/
│   ├── evaluation.json             # Selected model evaluation results for review
│   ├── STREAMING_VALIDATION.md      # Test methods/results and unverified behavior
│   ├── client_ua_counts.csv
│   ├── label_ua_build_version_count.csv
│   ├── label_ua_build_version_count2.csv
│   ├── label_ua_build_version_count2  # Previous statistics file, preserved
│   └── figures/                    # Charts and result illustrations
│
├── tests/
│   ├── fixtures/                   # Separate malformed inputs for validation
│   ├── test_features.py
│   ├── test_artifact.py
│   ├── test_paths.py               # Root/notebook working directories and relative paths
│   ├── test_streaming.py            # Fallback, checkpoints, idempotency, and model contract
│   ├── test_streaming_integration.py # Real RabbitMQ, crash/retry, and recovery
│   ├── support.py                   # Fixtures created in temporary directories
│   ├── Dockerfile.integration       # Isolated protocol validation through BuildKit
│   └── run_baseline.py              # Full-file/load harness, separate from the Compose demo
│
└── outputs/
    └── <run_id>/                   # Generated results for each replay
        ├── scores.csv
        ├── rejected.jsonl
        └── report.json
```

## Directory responsibilities

| Directory | Purpose | Git policy |
| --- | --- | --- |
| `src/session_scoring/` | Runtime code shared by training, offline scoring, and streaming. Sessions are scored independently. | Commit source code. |
| `artifacts/` | Deliver the fitted model and preprocessing so the pipeline runs without retraining. | Commit the artifact, matching manifest, and smoke input. |
| `config/` | Service configuration, currently RabbitMQ. Application settings are read through `config.py` and environment variables. | Commit defaults; do not commit real credentials. |
| `notebooks/` | EDA, experiments, and training results. Notebooks call shared package code. `archive/` contains timestamp notebooks whose dependencies were already missing before the refactor. | Commit notebooks needed for review. |
| `docs/` | Explain model decisions and streaming design. The root `README.md` is the entry point and links here. | Commit documentation. |
| `reports/` | Evaluation results, streaming validation, UA statistics CSVs, and selected figures supporting conclusions. | Commit results needed for review. |
| `tests/` | Validate parsing, artifact, delivery, and recovery contracts. | Commit tests and small fixtures. |
| `outputs/` | Scores, rejected records, and reports for each replay, separated by `run_id`. | Do not commit generated output. |

## Development and reorganization rules

- Share the parser and feature transformer between training and inference; the worker only uses fitted artifact state.
- Streaming must run with the supplied artifact without executing notebooks. Training is a separate command; demo commands must not retrain the model.
- Keep the three read-only source files at the root. Malformed-record experiments use `tests/fixtures/` or modify messages in memory.
- SQLite, producer checkpoints, and RabbitMQ data are stored in Docker named volumes. Do not commit databases, checkpoints, `.env`, logs, or virtual environments.
- Import source through the `session_scoring` package, installed using `pip install --no-deps -e .` after installing the lock file. Do not duplicate transformers in notebooks or root modules.
- Use `session_scoring.config.project_root()` and paths relative to the root; `SESSION_SCORING_ROOT` provides an override. Do not hard-code personal paths. When moving files, update related imports, notebook paths, documentation, and runtime configuration.
- The saved artifact contains custom classes from `session_scoring.features` and `session_scoring.training_pipeline`; it was not refitted during the refactor. Further module-path changes must preserve compatibility or re-export the artifact under the new package, update the manifest, and verify loading and smoke prediction.
