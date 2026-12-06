# Streaming pipeline design for Part 2 and Part 3

Status: an implementation of this spec is available. Validated behavior and environment limitations are documented in [STREAMING_VALIDATION.md](../reports/STREAMING_VALIDATION.md); implementation alone does not mean every acceptance criterion has passed.

The pipeline uses a Python producer, RabbitMQ, one Python scoring worker, and SQLite. Scoring is independent across sessions; the broker, checkpoints, and results are persisted for restart recovery.

## 1 Scope and acceptance requirements

File paths in this spec are relative to the project root, except Markdown links. Detailed layout and module responsibilities are in [AGENT.md](../AGENT.md). The services and streaming targets below define the implementation contract; see [README.md](../README.md) to run the pipeline and compare available results.

This spec covers Part 2 and Part 3 of [ASSIGNMENT.md](../ASSIGNMENT.md), along with the run instructions required in README. Part 1 supplies the artifact and preprocessing under the contract in section 3.

| Assignment requirement | Design response |
| --- | --- |
| Continuous stream replay | The producer reads records from stream_sessions.csv individually, using accelerated timestamps or a fixed rate |
| Load the model and score each session | The worker validates the artifact at startup, loads it once, then scores |
| Inspectable output | SQLite is the primary results store; exported scores.csv includes session_id and risk_score |
| A malformed record must not stop the stream | The worker recovers field errors; unrecoverable records receive a rejected outcome so processing can continue |
| Artifact included in the repository | artifacts/model.joblib and artifacts/manifest.json are committed with the source |
| Run on another machine | Docker Compose, dependency locks, Makefile, and README with exact commands |
| Explain model failures and slow consumers | Readiness states, retry, backpressure, and validation cases in sections 8 and 13 |

Scoring assumes that the session snapshot already contains the fields used by the model. The model predicts suspicious class 1. Scoring requires neither stream labels nor account history.

ASSIGNMENT.md, sessions_train.csv, and stream_sessions.csv are read-only source files under [AGENT.md](../AGENT.md). Fault experiments use separate fixtures or modify messages in memory.

## 2 Selected architecture

~~~mermaid
flowchart LR
    A[Read-only CSV] --> B[Python replay producer]
    B --> C[RabbitMQ durable queue]
    C --> D[Python scoring worker]
    M[Artifact and preprocessing] --> D
    D --> E[SQLite outcomes]
    E --> F[scores.csv and rejected.jsonl]
    B --> P[SQLite producer checkpoint]
    B --> O[JSON logs and stage timing]
    D --> O
~~~

| Component | Technology | Responsibility |
| --- | --- | --- |
| Producer | Python 3.12, asyncio, aio-pika, csv | Sequential reading, replay scheduling, publishing, and checkpoints |
| Broker | Single-node RabbitMQ, durable classic queue | Store and distribute messages, and track acknowledgments |
| Worker | Python 3.12, aio-pika, scikit-learn, joblib | Validate, build features, predict, persist, and ACK |
| Storage | sqlite3 in the Python standard library | Store checkpoints and outcomes in separate databases |
| Packaging | Docker Compose and Makefile | Build, run, validate, export, and stop the system |

The two long-running services are rabbitmq and worker. The producer runs for each replay; three containers are active during replay. The default scoring worker count is 1.

RabbitMQ retains messages while the worker is unavailable and redelivers after connection loss. SQLite suits a single writer and the assignment's small output. The trade-off is an additional broker to operate and dependence on one machine's disk.

Scoring is stateless: the same valid input and model artifact produce the same score within the specified numerical tolerance. Keeping a model in RAM does not create per-account processing history. Queue contents, checkpoints, results, and deduplication are infrastructure state.

## 3 Model artifact contract

Part 1 must supply these files before the pipeline runs:

| File | Contents |
| --- | --- |
| artifacts/model.joblib | Fitted preprocessing and classifier |
| artifacts/manifest.json | Model version, checksum, schema version, and compatible runtime |
| artifacts/smoke_input.json | A small input for load and prediction checks |
| requirements.lock / requirements-runtime.lock | Separate training/notebook and CPU runtime locks; ML libraries used to load the artifact retain matching versions |

The manifest must include model_version, model_sha256, feature_schema_version, raw_input_columns, positive_label, python_version, and dependency_versions. positive_label must be 1; select the correct probability column using the classifier's classes_.

The parser and feature transformer must be importable Python modules shared by training, offline scoring, and streaming. Custom transformers must not depend on notebooks or the module name __main__.

Preprocessing must handle missing values, new categories, and field errors in section 7 without changing feature count or order. The worker only transforms using fitted state; it must not refit imputers, encoders, or the model on the stream. Missing indicators are fixed during training.

At startup, the worker checks files, checksums, runtime/schema compatibility, and smoke prediction. It enters READY only when the score is finite and in [0, 1], and both sink and broker are usable. A risk score is not automatically a calibrated probability.

Each run uses one fixed model checksum. To change the model, finish the current run, validate the new artifact, and restart the worker before a new run. Dependencies and the artifact must be compatible within the serving image.

## 4 Message and identity contract

Each experiment has its own run_id. The producer stores a run manifest containing dataset checksum, model checksum, replay mode, replay configuration, and expected record count.

| Envelope field | Meaning |
| --- | --- |
| schema_version | Message schema version, initially 1 |
| run_id | Replay identity; unchanged on resume |
| event_id | SHA-256 of the dataset checksum and source_row, using a fixed concatenation format |
| source_sha256 | Source file checksum to detect input changes |
| source_row | Data record position, starting at 1 and excluding the header |
| payload_sha256 | Canonical JSON checksum of the raw record before recovery |
| model_sha256 | Checksum of the artifact assigned to the run |
| ingested_at | UTC time when the producer first begins publishing the record in the current attempt |
| trace_id | Identifier linking producer and worker logs |
| replay_flags | Flags such as missing_timestamp or out_of_order_timestamp |
| raw | Dictionary of original column values |

raw preserves CSV fields as strings or nulls. The producer does not coerce numeric values or parse sensor_payload before publishing. Field recovery belongs to the worker; the producer must not silently turn invalid input into valid values.

source_row is a CSV parser record number, not a physical line number, because CSV fields may contain newlines. Use csv.DictReader with correct newline handling. Do not include label in the payload.

Set AMQP message_id = event_id and correlation_id = trace_id; include run_id/schema_version in headers so messages remain identifiable if the body is invalid. Headers also include source_row, source/model/payload checksums, and ingested_at. The stable payload checksum keeps oversized-message quarantine idempotent after producer resume, even when envelope trace/timestamp values change.

Initial publication follows file order. Retry and redelivery may change receipt or completion order; scoring does not depend on this order, and export restores source_row order.

Each Compose project permits one active producer, protected by an interprocess lock on the state volume. Benchmark runs execute sequentially and wait for the previous run to drain. Resume requires the file, model checksum, and replay configuration to match the manifest; changing any of them requires a new run_id.

## 5 Producer and replay modes

The default is REPLAY_MODE=immediate: publish as quickly as bounded in-flight capacity and backpressure allow. Timestamp, fixed, and burst scheduling are optional modes.

### 5.1 Timestamp mode

Select REPLAY_MODE=timestamp to replay event-time gaps; REPLAY_SPEED defaults to 10000 in this mode. The publication schedule is shifted to replay start; original event_ts remains unchanged for features.

For a record with a valid timestamp:

~~~text
deadline_i = replay_start_monotonic
             + (event_ts_i - first_event_ts).total_seconds() / REPLAY_SPEED
wait_i = max(0, deadline_i - current_monotonic)
~~~

Use deadlines from a fixed anchor so publication time does not accumulate into later delays. Sleep asynchronously without busy-waiting or blocking heartbeats.

| Timestamp condition | Behavior |
| --- | --- |
| Valid and increasing | Publish at the deadline |
| Missing or unparseable | Publish immediately after the preceding record, preserve file order, and add a replay flag; raw event_ts remains missing/invalid |
| Earlier than the preceding record | Preserve file order; the deadline cannot precede the previous deadline; add a replay flag |
| Deadline missed due to backpressure | Publish when a slot and broker capacity are available; record replay_lag_ms |

For the current file, 1x takes nearly 60 days; 10000x has a nominal schedule of about 8 minutes 38 seconds. This is scheduled publication duration, excluding additional time from backpressure, restarts, and draining.

### 5.2 Load modes

| Mode | Configuration | Purpose |
| --- | --- | --- |
| timestamp | REPLAY_SPEED > 0 | Demonstrate varying arrival intervals |
| fixed | REPLAY_RATE > 0, in records/second | Benchmark steady load |
| burst | BURST_SIZE > 0, BURST_INTERVAL_S > 0 | Benchmark burst handling |
| immediate | Publish whenever a slot is available | Measure maximum processing capacity under backpressure |

Like timestamp mode, fixed uses a schedule anchored at replay start, avoiding additional processing time in each interval. burst publishes bounded groups and waits for the interval. All modes share the same message contract, model, and processing logic.

### 5.3 Publisher confirms and checkpoints

The queue has durable=true, exclusive=false, and auto_delete=false. Messages use persistent delivery mode, mandatory routing, and publisher confirms. Confirms acknowledge broker acceptance; consumer ACKs acknowledge processing. These are separate mechanisms. [RabbitMQ confirms and ACKs](https://www.rabbitmq.com/docs/confirms).

The producer uses one channel with at most PUBLISH_IN_FLIGHT=16 messages awaiting confirmation. It must not create unbounded tasks or read the entire file into RAM. Asynchronous publishing allows multiple pending confirms with bounded memory. [aio-pika publisher confirms](https://docs.aio-pika.com/rabbitmq-tutorial/7-publisher-confirms.html).

Checkpoints are stored in producer_state.sqlite, along with the run manifest and the highest source_row for which every preceding record has been confirmed. Confirms may complete out of order; the checkpoint advances only through a contiguous prefix, never past an unconfirmed record.

Publication timeout, connection loss, routing failure, or NACK must not advance the checkpoint. Retry with backoff, preserving event_id and payload checksum. An uncertain confirmation is handled by republishing and relying on sink deduplication.

After restart, reread the file from the checkpoint. For timestamp/fixed modes, reset the replay anchor to the next record to publish; do not wait through elapsed time from the file's beginning again. At EOF, wait for all confirms, persist producer_complete, and exit the producer. The worker continues waiting for messages.

## 6 Worker and result persistence

### 6.1 Lifecycle

~~~text
STARTING -> validate artifact and dependencies -> READY
     |                                             |
     v                                             v
BLOCKED_MODEL                                process message
     |                                             |
     +-> retry artifact validation                 +-> BLOCKED_INFRA on dependency failure
~~~

READY means the model passed its smoke test, the broker is connected, and the sink is writable. On model failure, the process continues updating state and retries with jittered backoff of 1, 2, 4 seconds up to 30 seconds; it does not register a consumer yet.

The consumer uses manual ACK and PREFETCH_COUNT=10. One worker processes one record at a time. Synchronous parsing, transformation, prediction, and SQLite I/O run in a dedicated executor thread so the event loop can maintain heartbeats and health updates. The SQLite connection is created and used in its owning thread.

Processing order:

1. Validate the envelope, run, and model checksum. If the run's model checksum differs from the loaded artifact, enter BLOCKED_MODEL without ACK; the correct worker/artifact is required for the run.
2. Look up an existing outcome by its idempotency key.
3. If an outcome with the same payload checksum exists, ACK and record a duplicate; do not predict again.
4. Validate raw input, recover field errors, and build features with the shared transformer under section 7. Rejected records go directly to committing a rejected outcome.
5. Check input features, predict the label-1 score, and verify a finite output in [0, 1].
6. Commit one terminal outcome to SQLite.
7. Emit timing logs after commit and ACK the message on its receiving channel.

On SIGTERM, stop receiving new messages and allow the current record up to 30 seconds to commit and ACK. If unfinished, close the channel so unacknowledged messages can be redelivered.

### 6.2 Result schema

results.sqlite contains runs and outcomes tables. The outcomes primary key is (run_id, event_id, model_sha256).

| Outcome column | Contract |
| --- | --- |
| run_id, event_id, source_row, source_sha256 | Link to the run and source record |
| session_id | Required for scored records; nullable for rejected records |
| model_version, model_sha256 | Identify the artifact used |
| payload_sha256 | Detect the same key with a different payload |
| risk_score | Finite number in [0, 1] for scored records; null for rejected records |
| status | scored, scored_degraded, or rejected |
| quality_flags | JSON array identifying missing or invalid fields |
| error_code, error_stage, error_message | Bounded diagnostic information |
| event_ts_raw, ingested_at, received_at, scored_at | UTC timestamps; scored_at marks prediction completion |

For valid session_id values, add a unique constraint on (run_id, session_id, model_sha256). The same key with a different payload checksum is ID_CONFLICT: record separate diagnostics and block the run for inspection; never silently overwrite a score.

Use transactions, journal mode DELETE, synchronous=FULL, and busy_timeout=5000 ms. Only the worker writes outcomes; the producer writes a separate checkpoint database. Export reads a snapshot of committed data and retries temporary locks. The simple journal configuration suits the MVP's single writer; consider WAL only after a separate benchmark. [SQLite atomic commit](https://www.sqlite.org/atomiccommit.html).

Quarantine consists of status=rejected outcomes in SQLite, with information to locate raw input; a RabbitMQ DLQ is unnecessary for the MVP. Unparseable bodies must retain diagnostics keyed by message_id and header run_id. If identity metadata is also invalid, use the body checksum as the quarantine key under invalid_envelope.

ACK rejected messages only after quarantine commit. Infrastructure failures must not become rejected records.

### 6.3 Export

Each run has these files under outputs/<run_id>/:

| File | Contents |
| --- | --- |
| scores.csv | scored and scored_degraded outcomes, including session_id, risk_score, model_version, status, and quality_flags |
| rejected.jsonl | Unscorable records and their reasons |
| report.json | Count reconciliation, latency, throughput, and run configuration |
| runtime.json | Runtime, dependencies, SQLite, images, artifact checksum, and CPU architecture |
| telemetry.jsonl | Attempt timings; one event may have multiple attempts |

scores.csv is sorted by source_row. Export writes a temporary file and atomically renames it so readers never see a partial file. Re-exporting a run does not create more scores.

## 7 Invalid-data policy

### 7.1 Assignment scope

The [assignment](../ASSIGNMENT.md) leaves malformed-record handling to the implementation, requiring that a bad record not stop the pipeline and that output include session_id and a risk score. This design prioritizes field recovery to score all 4,430 sessions in the supplied file. Unprocessable cases must receive outcomes for reconciliation and must not be silently skipped.

One scoring worker validates, applies fallbacks, predicts, and persists each message. A separate repair worker or retry queue is unnecessary for deterministic input errors: the same payload and artifact would encounter the same error again. Quarantine is a rejected SQLite outcome under section 6.2.

The MVP does not reject based on the number or proportion of missing fields. The assignment specifies no such threshold, and the imputer supports missing values. If identity is valid and an input matching the fitted schema can be built, the worker returns a score with missing/invalid-data flags. Heavy fallback use must be reported for review; a finite score does not guarantee prediction quality on severely incomplete data. Data-completeness rejection policies need further evaluation before production.

### 7.2 Shared schema validation and fallbacks

Validation has two layers: first determine whether the envelope/raw record is processable, then validate individual fields. raw must be an object and session_id a nonempty string after stripping whitespace. Missing account_id is recorded only in metadata because the model does not use account history. Missing feature keys are filled with null and flagged schema_missing_field before the pipeline; extra fields are recorded and ignored under the fixed schema. Never use message label as a feature.

The parser distinguishes natural missingness from malformed data. missing_fields records absent values; quality_flags records errors requiring recovery. Natural missingness in sensor_consistency and battery_level is handled as in training. Unexpected missingness in other model fields must be flagged so the outcome becomes scored_degraded.

| Case | Behavior |
| --- | --- |
| sensor_consistency or battery_level blank as in training | Impute using the artifact; retain a missing flag |
| Missing or invalid event_ts | Missing time features and timestamp_invalid; never substitute the current time |
| Any numeric column containing text, an invalid type, or a nonfinite number | Make only that field missing and add a field-specific flag |
| Negative timing/duration; negative or noninteger retry_count, visible_network_count, or process_count | Make the offending field missing and add a flag |
| battery_level, sensor_consistency, storage_free_ratio, or ram_used_ratio outside [0, 1]; hour_of_day not an integer in [0, 23] | Make the offending field missing and add a flag |
| step_ratio or noise_* | Accept finite numbers; do not infer a domain from training minima/maxima without a business definition |
| sensor_payload with an invalid type, invalid JSON, excessive nesting, or excessive field size | Make all sensor features missing, including presence; add sensor_payload_invalid; do not interpret this as sensor absence |
| An invalid sensor-stat type, negative var, negative/noninteger n, or numeric overflow | Preserve valid sensor statistics; make only invalid statistics missing and record specific errors |
| sensor_n_total overflow | Make the aggregate missing, preserve valid sensor features, and add a flag |
| Unparseable UA or version-component overflow | Make unreadable version features missing and record client_ua_invalid |
| Unknown permissions, invalid types, or unexpected missingness | Preserve valid permissions from the fixed vocabulary; record permission_unknown or permissions_missing as appropriate |
| New categories or unexpected missingness | Use the fitted encoder's handle_unknown policy or the defined missing token; add a flag for monitoring |

These domains are assumptions based on field meaning and must be documented in README and the deployment schema. They have been checked against both original files and add no domain errors to parseable numeric values. Do not clip values using stream quantiles or minima/maxima.

After parsing, every numeric feature must be finite or NaN. Catch input conversion errors and overflow at the relevant field before sklearn. After imputation and encoding, check feature count/order and finiteness before prediction. Only sensor_consistency uses a fitted imputation regressor; other missing numeric values use fitted medians. Do not refit preprocessing on the stream or change the feature schema for new input.

Default limits: MAX_MESSAGE_BYTES=1048576 for the entire body before decoding, MAX_SENSOR_PAYLOAD_BYTES=262144 for sensor JSON, MAX_UA_CHARS=512, and MAX_PERMISSIONS_CHARS=4096. Reject messages exceeding the body limit; fields exceeding their own limits become missing with flags. Configuration values must be validated and stored in the run manifest. Always check numeric text and sensor statistics for conversion errors and finiteness, even below size limits.

Offline scoring and the worker must share these guards and fallbacks. When adding guards to the shared parser, update manifest/checksums and revalidate the artifact under section 3. Full-file validation must not rely solely on the 8 known malformed rows.

### 7.3 Outcome classification and error boundaries

| Category | Worker behavior |
| --- | --- |
| Complete input or only supported natural missingness | Predict, commit scored, then ACK |
| Recoverable field errors, including multiple simultaneous errors | Fall back, predict, commit scored_degraded with quality_flags, then ACK; continue to the next message |
| Undecodable body, non-object raw, invalid session_id, unsupported envelope schema, or whole-message limit violation | Commit rejected with error_code and source identity; ACK only after quarantine commit; continue to the next message |
| A classified input error prevents contract-compliant feature construction | Commit rejected with a specific error_stage, then ACK; do not retry the same data indefinitely |
| Unloadable artifact or incompatible runtime/schema/run model checksum | BLOCKED_MODEL, readiness false, retain unacknowledged messages; validate the artifact before continuing |
| Temporary broker or sink failure | Retry with backoff under section 8; retain unacknowledged messages, without rejection |
| Prediction returns NaN, an incorrect shape, or a postprocessing feature-contract violation | Record a model/runtime error, block scoring, and retain unacknowledged messages; do not fabricate scores |

Each message has its own error boundary. Known data errors require specific codes, including decoding, type, range, overflow, and schema errors. Do not catch every Exception and assign score 0, reject, or ACK. An unclassified exception must be logged and move the worker to FAILED without ACKing the current message. This indicates an implementation/runtime defect to fix, not successful malformed-record handling. Restarting does not replace fixing programming errors.

### 7.4 Supplied-file acceptance and CSV source limits

For the current file, recovery must handle 2 missing timestamps, 2 invalid sensor JSON payloads, 2 handshake_ms=N/A values, and 2 retry_count dash values. Expect 4,422 scored, 8 scored_degraded, and 0 rejected; report natural missingness separately.

scores.csv must contain all 4,430 unique session_id values and finite risk_score values in [0, 1]. Quarantine is an exceptional path, not a way to omit the 8 malformed baseline records. Do not compensate with fixed scores of 0/0.5. Extended fixtures must demonstrate that a valid record after an invalid one is still processed.

A CSV file-structure error must stop the producer with its checkpoint intact and report the last read position. Record boundaries cannot be reliably recovered from broken quotes/newlines. Broker and worker remain running; after supplying a valid source, replay using a new run. Report missing or unreadable files clearly and never treat them as complete.

## 8 Delivery and failure recovery

Delivery is at-least-once, with idempotent result writes. The guarantee assumes intact persistent volumes and disks; it is not multi-host HA.

| Failure | Behavior and recovery condition |
| --- | --- |
| Producer dies before confirmation or checkpoint | Resume from the checkpoint; duplicate publication is possible and the sink deduplicates |
| Worker dies before commit | Unacknowledged message is redelivered |
| Worker dies after commit but before ACK | Redeliver, find the existing outcome, then ACK |
| Broker restarts | Durable queue uses a persistent volume; clients reconnect and republish uncertain records |
| Temporary SQLite lock or I/O error | Do not ACK; retry with backoff |
| Prolonged dependency failure | After at most 5 local retries, close the consumer channel, enter BLOCKED_INFRA, and periodically check/reconnect |
| Slow consumer | Prefetch bounds deliveries; the producer experiences backpressure; monitor growing backlog and message age |
| Queue reaches its limit | Reject new publishes; the producer keeps its checkpoint and retries, without dropping old records |
| Model cannot load | BLOCKED_MODEL, readiness false, messages wait in the broker |
| Disk full or write permission lost | BLOCKED_INFRA, no ACK; restore disk capacity/permissions |

Dependency backoff has a 30-second cap and jitter. Local retries are bounded to prevent tight loops; dependency recovery checks continue until the service stops.

The queue limits ready message bodies to 64 MiB, with overflow=reject-publish. Unacknowledged messages and metadata are outside this ready-body limit; prefetch and container RAM limits provide additional resource controls. [RabbitMQ queue length limit](https://www.rabbitmq.com/docs/maxlength).

Compose restarts the worker after an abnormal process exit. A failing healthcheck only reports state; Docker Compose does not automatically restart a container merely because it is unhealthy. The worker recovers known dependency failures itself.

## 9 Observability and latency

Use structured JSON logs and per-event telemetry by default, without another observability container. Logs include UTC timestamp, service, run_id, event_id, trace_id, attempt_id, model_version, stage, status, and duration when applicable.

| Measurement | Definition |
| --- | --- |
| replay_lag_ms | Actual publication time minus scheduled deadline |
| publish_confirm_ms | Publication-attempt start to confirmation |
| delivery_delay_ms | ingested_at to worker receipt; includes publication, transport, and queuing |
| parse_validate_ms | Envelope parsing and raw-field validation |
| feature_transform_ms | Feature construction, imputation, and encoding using the artifact |
| predict_ms | Classifier call |
| persist_ms | Outcome-write transaction through successful commit |
| end_to_end_ms | ingested_at through successful commit, emitted in telemetry after commit |

Do not add publish_confirm_ms to delivery_delay_ms because they may overlap. Do not subtract historical event_ts from the current time to calculate processing latency. Stage durations use a monotonic clock; E2E uses UTC on the same host and records invalid samples if the clock jumps.

Also track received attempts, duplicate deliveries, committed outcomes by status, retries, queue depth, oldest unfinished message age, model readiness, CPU, and peak RAM. Outcome counts must come from the database; in-memory counters are only observational.

trace_id links producer and worker logs. OpenTelemetry spans with context in message headers are optional extensions; exporters must be asynchronous, and telemetry failures must not block scoring. session_id/event_id belong in logs or traces, not aggregate metric labels.

The outcome's committed_at is captured inside the transaction; telemetry commit_finished_at is captured immediately after commit returns and is used for E2E. Exclude duplicate cache hits from scoring benchmarks and report telemetry coverage. A crash between commit and logging can omit timing; missing logs do not imply missing outcomes.

Initial benchmark targets on the configuration in section 10 are predict p95 below 5 ms, worker p95 below 25 ms, and E2E p95 below 500 ms at 100 records/second after warm-up, without sustained backlog growth. These are measurement goals, not assignment latency requirements. If missed, report the bottleneck and measured throughput rather than dropping durability or excluding records.

## 10 Resource limits and configuration

The default is CPU execution with one worker; the target validation environment allocates 2 vCPU and 4 GiB RAM to Docker.

| Service | CPU limit | RAM limit |
| --- | --- | --- |
| Producer | 0.25 | 128 MiB |
| RabbitMQ | 1.00 | 1 GiB |
| Worker | 0.75 | 512 MiB |
| Total container limits | 2.00 | 1,664 MiB |

Apply cpus and mem_limit in Compose. CPU limits are quotas, not dedicated cores. RAM excludes operating-system and Docker overhead. These are initial budgets; publish a minimum configuration only after validating startup/model loading and load handling. [Docker Compose resource configuration](https://docs.docker.com/reference/compose-file/container-spec/).

The worker sets OMP_NUM_THREADS=1, OPENBLAS_NUM_THREADS=1, and MKL_NUM_THREADS=1. RabbitMQ uses an absolute memory watermark of 512 MiB, below its container limit; the watermark is a throttling threshold, not a hard cap. Recheck the watermark when changing broker RAM. [RabbitMQ memory configuration](https://www.rabbitmq.com/docs/memory).

| Setting | Default |
| --- | --- |
| REPLAY_MODE / REPLAY_SPEED | immediate / 10000 (speed applies only to timestamp mode) |
| REPLAY_RATE | 100 records/second, fixed mode only |
| BURST_SIZE / BURST_INTERVAL_S | 100 records / 1 second, burst mode only |
| PUBLISH_IN_FLIGHT / PREFETCH_COUNT | 16 / 10 |
| MQ_HOST / MQ_PORT / MQ_QUEUE | rabbitmq / 5672 / sessions.input |
| MQ_USER / MQ_PASSWORD | Internal demo values in .env.example; explicitly documented in README |
| STREAM_PATH | ./stream_sessions.csv (relative to the project root) |
| MODEL_PATH / MODEL_MANIFEST_PATH | ./artifacts/model.joblib / ./artifacts/manifest.json |
| STATE_DIR / OUTPUT_DIR | ./state / ./outputs |
| RUN_ID | Required for replay, resume, report, export, and verify |
| MAX_MESSAGE_BYTES / MAX_SENSOR_PAYLOAD_BYTES | 1048576 / 262144; limit policy in section 7.2 |
| MAX_UA_CHARS / MAX_PERMISSIONS_CHARS | 512 / 4096 |
| LOG_LEVEL | INFO |

No hostname or credential may depend on a personal machine. .env is created from .env.example and allows overrides for CPU/RAM, connections, paths, and replay mode. Validate configuration before reading the stream; reject negative values, unsupported modes, and path-unsafe RUN_ID values with clear errors.

Container logs rotate at 10 MiB per file, retaining 3 files. Benchmark telemetry is stored per run; old runs require deliberate cleanup. Do not automatically delete an active run or clear the queue to free space.

## 11 Packaging and reproducibility

Use Python 3.12; the submission must pin an exact patch version and image digest. Pin the RabbitMQ patch version/image digest as well. Do not use latest tags. requirements-runtime.lock pins direct and transitive dependencies for the serving image; requirements.lock is for training/notebooks. The runtime image does not install Jupyter, XGBoost, or CUDA because the current artifact is sklearn Logistic Regression; update the runtime lock if the artifact type changes.

Running the pipeline does not require Python, a JDK, or scikit-learn on the host. The host needs a shell, make, a running Docker Engine or Docker Desktop, Compose v2 supporting up --wait, and internet for the initial build/pull. README must include version checks and prerequisite installation instructions for supported operating systems, including manual steps.

The same application image serves the producer, worker, and validation/export CLIs. Build from locks; do not resolve new dependencies at container startup. After build, scoring uses the supplied artifact; make up, make replay, and make demo must not train the model.

Mount source CSVs and artifacts read-only. RabbitMQ uses the named volume broker_data; checkpoints and SQLite use app_state. outputs is a relative bind mount inside the repository so reviewers can open files directly. Databases use local Docker volumes, not a network filesystem.

Services communicate over the Compose network; broker and metrics ports are not exposed to the host by default. Optional debug ports must be configurable and documented. Check health through commands inside containers.

The worker updates its local heartbeat and state every 5 seconds. Healthchecks pass only when state=READY, the heartbeat is no older than 30 seconds, and the artifact checksum matches. The broker uses healthcheck tools bundled in its image. depends_on only helps startup ordering; clients must still reconnect after later dependency failures.

Validate on linux/amd64; on an arm64 development machine, also validate linux/arm64 or document the compatibility mode used. Do not hard-code the platform to match a laptop. runtime.json must record the architecture actually tested.

## 12 Repository structure and Makefile

~~~text
src/session_scoring/     # Feature parsing, training, artifact, and streaming runtime
artifacts/              # Fitted model, manifest, and smoke input
notebooks/              # Training and EDA; archive/ holds historical notebooks
config/                 # Broker configuration
reports/                # Evaluation results and selected statistics for review
tests/                  # Validation; fixtures/ contains separate malformed inputs
outputs/<run_id>/       # Replay results, excluded from Git
docs/                   # Technical notes and streaming spec
sessions_train.csv      # Read-only source at the root
stream_sessions.csv     # Read-only source at the root
ASSIGNMENT.md
AGENT.md
pyproject.toml
.env.example
requirements.lock
Dockerfile
compose.yaml
Makefile
README.md
~~~

features.py is shared with Part 1. Tests focus on parsing, delivery, and recovery contracts rather than mirroring implementation line by line.

| Target | Contract |
| --- | --- |
| make init | Create .env if absent and the outputs directory; preserve existing configuration |
| make build | Build the application image and pull the pinned broker image |
| make check | Validate configuration, artifact, checksum, smoke prediction, and runtime in an app container |
| make up | Start broker and worker, wait for health with a 120-second timeout; failures return a nonzero exit code |
| make replay RUN_ID=demo-001 | Create or resume a run; keep the producer in the foreground until all messages are confirmed |
| make wait RUN_ID=demo-001 | Wait for producer_complete and all terminal outcomes; default timeout 300 seconds, without deleting messages |
| make export RUN_ID=demo-001 | Export scores.csv and rejected.jsonl in an app container |
| make report RUN_ID=demo-001 | Write report.json and runtime.json, and display a summary |
| make verify RUN_ID=demo-001 | Validate reconciliation, score validity, and baseline conditions |
| make demo RUN_ID=demo-001 | Sequentially run init, build, check, up, replay, wait, export, report, and verify |
| make test | Run container tests; keep experimental fixtures and output separate from the baseline |
| make logs | View producer/worker/broker logs |
| make down | Stop and remove containers/network, preserving volumes and output |

Multi-step targets must run sequentially and stop on failure; do not rely on prerequisite ordering when make -j is used. CLIs and Make targets return nonzero exit codes for timeouts, invalid artifacts, or failed acceptance checks.

README's How to run section must list this exact sequence after prerequisites are installed:

~~~sh
make init
make build
make check
make up
make replay RUN_ID=demo-001
make wait RUN_ID=demo-001
make export RUN_ID=demo-001
make report RUN_ID=demo-001
make verify RUN_ID=demo-001
make down
~~~

For fixed-rate benchmarks, the CLI contract is:

~~~sh
make up
make replay RUN_ID=load-100 MODE=fixed RATE=100
make wait RUN_ID=load-100
make export RUN_ID=load-100
make report RUN_ID=load-100
make down
~~~

Make maps MODE, SPEED, RATE, BURST_SIZE, and BURST_INTERVAL_S to producer environment variables. Resume reuses RUN_ID and stored configuration. New runs have separate output. make wait may complete with rejected outcomes; make verify requires 0 rejected for the current baseline.

After the producer finishes, worker and broker remain active. README must state outputs/demo-001/scores.csv and expected counts. Volume deletion must be a separate, deliberate action, outside make down and demo.

## 13 Experiments and acceptance criteria

Each experiment has its own RUN_ID, metadata, and output. Fault injection uses fixtures or test hooks in the test environment and never modifies source data. Configuration comparisons keep the model checksum and feature schema fixed.

| ID | Experiment | Pass condition |
| --- | --- | --- |
| T01 | Accelerated timestamp baseline on the full file | 4,430 terminal outcomes; 4,422 scored, 8 scored_degraded, 0 rejected; scores.csv contains 4,430 unique session_id values |
| T02 | Compare streaming with the offline adapter using identical raw input and fallbacks | Absolute score difference no greater than 1e-6; offline parity is not model-quality evaluation |
| T03 | Fixtures for every numeric column, domains, null/invalid types, and multiple simultaneous field errors | Correct fallback/flags and finite contract-compliant scores; unchanged feature schema and no missing-ratio rejection threshold |
| T03a | Sensor-stat/aggregate overflow, oversized UA versions, deep/invalid JSON, and input limits | Field errors recover; oversized messages are rejected with error codes; known input errors do not terminate the worker |
| T03b | Valid → recoverable malformed → unrecoverable → valid | Four correctly classified terminal outcomes; rejection persists before ACK; the last record is scored; replay creates no duplicate outcomes |
| T04 | Missing model, invalid checksum, or dependency/schema mismatch | Readiness false, no fabricated scores, messages retained in queue; a valid artifact allows READY |
| T05 | Kill the worker before commit and after commit before ACK using test hooks | Complete outcomes after restart; no duplicate scores or overwritten payloads |
| T06 | Kill the producer with pending confirms, then resume | Checkpoint never crosses a confirmation gap; complete outcomes after resume |
| T07 | Restart the broker while publishing/consuming | Clients reconnect, no event loss after replay/retry, successful reconciliation |
| T08 | Temporarily make the sink unwritable | No premature ACK; clear blocked state; processing resumes after sink recovery |
| T09 | Deliberately slow worker and small fixture queue | Effective backpressure, bounded RAM, no drop-oldest; full drain after capacity is restored |
| T10 | Fixed 10/50/100 records per second, burst, and immediate | Report offered/admitted/processed rates, p50/p95/p99, CPU, peak RAM, backlog, and model checksum; record actual sustainable throughput |
| T11 | EOF, SIGTERM, re-export, and resume of a completed run | Worker remains alive at EOF; correct shutdown; idempotent export; resume adds no outcomes |
| T12 | Fresh checkout and new volumes, following README | Build and run without retraining, personal paths, or host Python; all required commands and artifacts are present |

After producer_complete, reconcile a valid run using unique event counts:

~~~text
N_input_unique =
    N_scored + N_scored_degraded + N_rejected + N_pending
~~~

The run manifest supplies the expected publication count; producer_complete is recorded only after all confirms. N_pending counts run event_id values without terminal outcomes, not raw queue messages, because delivery can be duplicated. After draining, N_pending=0 and total outcomes must equal the file's record count. Duplicate deliveries and retries do not increase unique input counts.

Run T12 in a clean Docker environment allocated 2 vCPU and 4 GiB RAM. Record startup time, peak model-loading RAM, and post-warm-up metrics separately. Do not claim identical CPU quotas provide identical latency across CPUs; README reports hardware and measured results.

No data loss, no duplicate writes, continued processing after malformed records, and execution from a fresh checkout are mandatory checks. Section 9 latency goals require measurement and explanation; they do not replace these correctness checks.

## 14 Limitations and scaling

The design uses one host, one broker, and one scoring writer. Physical disk failure or persistent-volume loss requires backup/replication; container restart does not recover lost storage. When the model is unusable, the system retains data and reports blocked state; valid scores require a working artifact.

As volume grows, measure bottlenecks before adding workers; also reconsider the sink, total CPU/RAM, and output order. Multiple workers on the same queue share jobs, and completion order may differ from publication order. Stateless scoring permits this; export still sorts by source_row.

Production needs HA/backup, credential management, centralized monitoring and alerting, artifact operations/rollback, retention, and feedback labels to monitor model quality. Adding account-history features requires a state store, event-time semantics, and consistent offline/online computation.

## 15 Technical references

- Scope and output requirements: [ASSIGNMENT.md](../ASSIGNMENT.md).
- Confirms and ACKs: [RabbitMQ Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/confirms).
- Bounded asynchronous publishing: [aio-pika Publisher Confirms](https://docs.aio-pika.com/rabbitmq-tutorial/7-publisher-confirms.html).
- Rejecting new publishes when full: [RabbitMQ Queue Length Limit](https://www.rabbitmq.com/docs/maxlength).
- Watermarks and throttling: [RabbitMQ Memory Configuration](https://www.rabbitmq.com/docs/memory).
- Sink transactions: [SQLite Atomic Commit](https://www.sqlite.org/atomiccommit.html).
- CPU and memory limits: [Docker Compose Container Specification](https://docs.docker.com/reference/compose-file/container-spec/).
- Startup readiness: [Docker Compose up](https://docs.docker.com/reference/cli/docker/compose/up/).
