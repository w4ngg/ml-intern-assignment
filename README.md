# Session risk scoring

CPU pipeline using a pretrained artifact: **CSV replay → RabbitMQ → one scoring worker → SQLite**. Each session is processed independently. Streaming startup does not include training.

## How to run

The host needs a shell, `make`, internet, a running Docker Engine/Docker Desktop, and a Compose plugin supporting `up --wait`. Python and a JDK are not required on the host. If Docker is not installed, follow the [prerequisites](docs/PREREQUISITES.md) first. The initial Compose budget is 2 CPU quota in a Docker environment with 4 GiB RAM; this is a target configuration, not a certified minimum.

From the project root of a fresh checkout, run these commands in order:

```sh
docker version
docker compose version
make init
make build
make check
make up
make replay RUN_ID=demo-001
make wait RUN_ID=demo-001
make export RUN_ID=demo-001
make report RUN_ID=demo-001
make verify RUN_ID=demo-001
```

`make check` validates configuration, artifact checksum/schema/runtime, and smoke prediction. Expect `status: "ok"`, model `logistic_regression-v2`, and a score near `0.01006605`. `make up` waits for broker and worker readiness, with a 120-second timeout.

By default, the producer uses **immediate mode**: it publishes as quickly as publisher confirms and backpressure allow, without waiting for timestamp gaps. Original event timestamps are preserved for model features. Completion time depends on worker throughput and queue backlog. `make replay` finishes after all messages are confirmed by RabbitMQ; `make wait` then waits for all outcomes to be committed. At producer EOF, the broker and worker remain running.

Expect **4,430 outcomes: 4,422 scored, 8 scored_degraded, 0 rejected**. `outputs/demo-001/scores.csv` contains 4,430 unique `session_id` values and finite risk scores in [0, 1]. `make verify` also compares scores against offline batch scoring on the same input, with a maximum tolerance of 1e-6.

To stop services while preserving the queue, checkpoints, and results:

```sh
make down
```

`make demo RUN_ID=demo-001` runs init through verify sequentially and leaves services running for inspection. Resume with the same `RUN_ID`, file, artifact, and replay configuration; a completed run is not republished. Choose a new ID for a new experiment or a change of mode. Existing timestamp runs must be resumed with their original settings, such as `MODE=timestamp SPEED=10000`. Start a new run only after the previous one has drained.

## Replay and configuration

Four producer replay modes are available. They use the same model, scoring worker, and failure handling; only message scheduling changes.

| Mode | Behavior | Parameters |
| --- | --- | --- |
| **`immediate` (default)** | Publish as quickly as possible within in-flight and broker limits; useful for a quick run and measuring processing capacity. | No rate or speed parameter |
| `timestamp` | Preserve relative event-time gaps, divided by a speed factor. At 10000x, the supplied file has a nominal schedule of about 8 minutes 38 seconds. | `SPEED=10000` |
| `fixed` | Schedule a fixed number of records per second; useful for comparing latency at controlled load. | For example, `RATE=30` |
| `burst` | Publish bounded groups at regular intervals to test bursts. | `BURST_SIZE=100 BURST_INTERVAL_S=1` |

Examples below are separate runs; wait for each run to drain before starting another:

```sh
make replay RUN_ID=immediate-001
make replay RUN_ID=timestamp-001 MODE=timestamp SPEED=10000
make replay RUN_ID=fixed-001 MODE=fixed RATE=30
make replay RUN_ID=burst-001 MODE=burst BURST_SIZE=100 BURST_INTERVAL_S=1
```

For each run, wait, export, report, and verify using the same ID. For example:

```sh
make wait RUN_ID=immediate-001
make export RUN_ID=immediate-001
make report RUN_ID=immediate-001
make verify RUN_ID=immediate-001
```

`RATE` applies only to `fixed`; `SPEED` applies only to `timestamp`. Immediate mode may build a backlog and increase E2E latency even when inference is fast. Backpressure limits publication, but does not automatically add workers or tune the replay rate.

`make init` creates `.env` only if it does not exist. Edit `.env` to change the broker, paths, message/field limits, CPU/RAM, and replay defaults; see [.env.example](.env.example). Fresh checkouts use `REPLAY_MODE=immediate`; existing checkouts should update that value in their own `.env` if still set to `timestamp`. Make arguments `MODE`, `SPEED`, and `RATE` override replay settings. `WAIT_TIMEOUT_S` increases the drain timeout. `.env` contains demo credentials used within the Compose network; RabbitMQ ports are not exposed to the host by default.

When changing broker RAM, keep `MQ_MEMORY_WATERMARK` below `BROKER_MEMORY`. CSVs and artifacts are mounted read-only. `broker_data` stores RabbitMQ data; `app_state` stores the two SQLite databases and health state. `outputs/` contains inspectable results and is excluded from Git. `make down` does not delete volumes.

More detail information at [Streaming Spec](docs/STREAMING_SPEC.md)
## Model and feature engineering
The inference pipeline operates under a **stateless assumption**, scoring each session independently from its own payload and the in-memory model artifact without querying historical account activity. This design keeps inference latency low, avoids training–serving skew from time-windowed aggregations, and enables seamless horizontal scaling across RabbitMQ competing consumers since workers share no memory and messages require no strict ordering.

The deliberate trade-off is that the model is blind to **stateful fraud signals**: it cannot detect velocity attacks (such as an account firing dozens of individually normal-looking sessions within minutes), sudden behavioral drift relative to a user's historical baseline (e.g., an abrupt change in `client_ua`, `granted_permissions`, or session cadence), or duplicate `session_id` deliveries under RabbitMQ's at-least-once guarantee. Capturing these patterns in production would require introducing an online feature store (e.g., Redis) or a stateful stream processor alongside key-partitioned routing by `account_id`, trading simplicity and minimal latency for richer temporal context.

The current artifact contains **Logistic Regression, C=0.01, class_weight=balanced**, with all fitted preprocessing. `account_id` is used only for account-based splitting, not as a feature. `session_id` identifies outputs. Features include:

- `event_ts`: UTC daily and weekly cycles; invalid timestamps become missing and are not replaced with the current time.
- `sensor_payload`: a fixed schema of 8 sensors, each with presence, mean, var, and n; plus sensor_count and total n. Absent sensors have presence=0 and missing statistics; unreadable payloads also have missing presence. `var=0` is valid.
- `granted_permissions`: 10 flags from a fixed vocabulary.
- `client_ua`: normalization and major/minor/patch extraction, without duplicating OS/channel columns.
- Numeric/categorical snapshot fields: fitted imputers and encoders; unseen categories follow the fitted encoder's policy. Missing sensor consistency uses a fitted regressor; other missing numeric values use fitted medians.

Average Precision (AP) is the primary metric because suspicious sessions make up only about 4.2% of the training data; it summarizes precision and recall across decision thresholds. Class-1 recall measures how many suspicious sessions are detected, while class-1 precision measures how many flagged sessions are actually suspicious. Reporting both at the reference threshold shows the trade-off between missed suspicious sessions and false alerts.

Development CV and internal test are split by account to reflect unseen stream accounts. Average Precision selects the model; at the reference threshold of 0.5, internal test before full refit produced **AP 0.8863, class-1 precision 0.5045, and class-1 recall 0.9339**. Full-dataset EDA preceded holdout creation, so this is not a completely blind test. The final artifact was refitted on all training data; these metrics belong to the evaluation checkpoint before full refit. Risk scores are uncalibrated and should not automatically be interpreted as real-world risk probabilities.

Details: [training notebook](notebooks/training.ipynb), [manifest](artifacts/manifest.json), and [technical notes](docs/technical_docs.md). Scoring assumes the supplied snapshot fields are already available; whole-session statistics would not yet exist if intervention were needed at session start.

## Pipeline, durability, and failures

```mermaid
flowchart LR
    CSV[Read-only CSV] --> P[Replay producer]
    P --> Q[RabbitMQ durable classic queue]
    Q --> W[Scoring worker]
    A[Fitted artifact] --> W
    W --> DB[SQLite outcomes]
    DB --> O[scores.csv / rejected.jsonl]
    P --> C[SQLite checkpoint]
```

The producer reads CSV records individually, preserves raw strings/nulls, and publishes persistent messages with publisher confirms. At most 16 publishes await confirmation; the checkpoint advances only through the contiguous confirmed prefix. A lock allows only one producer to use the state volume.

The worker loads the model once when ready and processes records sequentially with prefetch=10. Parsing, transformation, prediction, and SQLite run in one executor thread so the event loop can maintain heartbeats. Results are committed with `synchronous=FULL` **before ACK**. Delivery is at-least-once; event/run/model keys and payload checksums prevent duplicate writes. A crash after commit but before ACK causes redelivery and a cache hit.

| Situation | Behavior |
| --- | --- |
| Recoverable field error | Fall back only for that field, score with quality flags, and continue. |
| Unprocessable raw/envelope, invalid session_id, oversized body | Persist rejection before ACK; do not substitute a score of 0 or 0.5. |
| Missing/corrupt artifact or runtime/schema/model mismatch | BLOCKED_MODEL; do not consume/ACK until recovery. |
| Temporary broker or SQLite failure | Keep messages unacknowledged, retry with backoff, and close/reconnect channels when needed. |
| Slow consumer or full queue | Prefetch bounds in-flight deliveries; the 64 MiB ready-body queue rejects new publishes, and the producer retries without advancing its checkpoint. |
| Same event/session identity with a different payload | Record a conflict and block for review; do not overwrite. |
| Structurally invalid CSV quotes/newlines | Stop the producer with its checkpoint intact; broker and worker remain running. |
| Unclassified programming/runtime error | FAILED; do not ACK the current message or disguise the error as rejection. |

Numeric domains follow field meaning: timing/duration must be nonnegative; counts must be nonnegative integers; battery/consistency/storage/RAM ratios must be in [0, 1]; hour_of_day must be an integer in [0, 23]. Step ratio and noise only need to be finite. Values are not clipped to stream minima/maxima. Default limits: 1 MiB body, 256 KiB sensor JSON, 512 UA characters, and 4096 permission characters. Missing schema fields become null with a flag; rejection does not depend on the missing-field ratio. Offline and streaming use the same guards.

## Observability and validation

```sh
make logs
make test
make test-integration
```

`make test-build` provides isolated BuildKit validation when builds work but service containers cannot start: it runs real RabbitMQ and the application in one network namespace and exports results to `outputs/build-validation/`. It does not replace validation of Compose networking, named volumes, healthchecks, and resource quotas.

`make test` runs unit/regression tests in the image. `make test-integration` adds real RabbitMQ and worker/producer subprocesses using separate fixtures: malformed records, crashes before/after commit, producer resume, model recovery, sink locks, backpressure, and oversized messages. Tests do not modify the three source files. `make test-local` uses `.venv` if the development environment is installed.

Each `outputs/<run_id>/` contains scores, rejected records, reports, runtime metadata, and telemetry JSONL. Stages include trace_id and parse/transform/predict/persist durations; E2E is measured **after commit returns**. Historical event_ts is not used to calculate processing latency. Reports exclude duplicates from scoring latency, omit 50 warm-up samples when enough samples exist, report telemetry coverage, and obtain outcome counts from SQLite. Telemetry is best effort and is not the reconciliation source of truth.

Measured results and environment limitations are in [STREAMING_VALIDATION.md](reports/STREAMING_VALIDATION.md). Targets of predict p95 <5 ms, worker p95 <25 ms, and E2E p95 <500 ms at 100 records/s are benchmark goals, not guaranteed latency on every machine. Repeat validation under the actual Compose quotas before claiming a minimum configuration.

## Trade-offs and scaling

RabbitMQ fits per-session scoring jobs and ACK/redelivery tests within this assignment. A single-node classic queue keeps setup small but has no replication; an intact volume supports restart recovery, not protection against disk/host loss. SQLite simplifies the demo but has one writer. Both choices need reconsideration for HA or multiple writers.

As volume grows, measure stage bottlenecks first. Stateless scoring permits more workers, alongside sink changes or batched writes. If the broker becomes the bottleneck, split queues or consider Streams. Kafka is worth considering for retention/replay and multiple independent consumers. Production needs HA/backup, credential management, alerting, retention, artifact rollout/rollback, and feedback labels to monitor model quality.

Repository layout: [AGENT.md](AGENT.md). Historical timestamp notebooks with missing dependencies are in [archive](notebooks/archive/README.md). Training is reproduced separately through notebooks and `requirements.lock`; runtime uses `requirements-runtime.lock` to avoid installing Jupyter/XGBoost/CUDA for the current sklearn artifact.
