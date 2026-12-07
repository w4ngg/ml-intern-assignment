# Stateful Session Scoring — Draft Plan

Status: design proposal, not implemented or benchmarked. The delivered pipeline and artifact remain stateless. This document defines a stateful MVP and a framework-based alternative; it does not claim that account history improves model quality.

Baseline contracts and preprocessing are documented in [STREAMING_SPEC.md](STREAMING_SPEC.md) and [technical_docs.md](technical_docs.md).

## 1. Objective and architecture decision

Test whether an account's earlier sessions improve detection of persistent suspicious behavior and changes from its usual pattern. Use `account_id` as a state key, never as a categorical model feature. Model weights remain fixed during serving; only observed account history changes.

Two implementations should share the same feature definitions and offline reference:

- **Option A — RabbitMQ + Python + SQLite:** the first prototype, extending the existing stack with explicit state management.
- **Option B — Kafka + Apache Flink + Python scoring:** an alternative with framework-managed keyed state and checkpoint recovery. RabbitMQ can remain at ingress through a bridge.

RabbitMQ is a broker, not the component that computes historical features. Option A implements that logic in Python; Option B delegates state ownership, partitioned execution, and recovery to Flink. Use Option A to establish feature value before accepting Option B's additional operational cost.

## 2. Feature definitions and bounded history

Historical features for session i use eligible observations strictly before i; the current session is appended only after its features have been built. Store observed, valid values rather than imputed values or model predictions. Labels must never enter state.

| Group | Initial candidates and definitions |
| --- | --- |
| Activity | Count of earlier accepted observations; seconds since the previous eligible session; counts in the preceding 1 hour and 24 hours. |
| Network/session behavior | Median, mean, and population standard deviation over the previous 5/20 eligible sessions within 24 hours; current-minus-previous/median differences for handshake, retries, scan duration, visible networks, session duration, and step ratio. |
| Client/connection | Changes and novelty in normalized OS, build channel, version components, and connection type within retained history. |
| Permissions | Added/removed permission counts, set distance from the previous eligible session, and frequencies within retained history. |
| Sensors | Changes in reported sensor sets, consistency deviations, and historical mean/var/n for each sensor separately; preserve units and missingness. |
| Resources | Previous-value differences and rolling summaries for battery, RAM usage, free storage, and process count. |

For a timestamp t and window W, count only eligible observations with `t - W <= event_ts < t`. Rolling numeric statistics require at least three valid historical values for that field; a z-score requires nonzero standard deviation. Undefined statistics and current-minus-history differences with invalid operands remain missing.

Keep missing indicators and `history_count`, `history_available`, and `history_truncated` indicators so the model can distinguish cold starts from normal values. An unreadable permission/sensor payload is unknown, not an empty set. Define set distance as 0 for two valid empty sets and 1 for one empty and one nonempty set; otherwise use Jaccard distance.

Initial bounds:

- Keep at most 20 parsed observations within the preceding 24 hours for rolling summaries and novelty.
- Maintain a separate timestamp deque for exact 1-hour/24-hour counts, capped at 4,096 entries per account.
- If the timestamp cap truncates a live window, flag it and return missing for affected window counts until the omitted timestamps have aged out. Do not silently report an undercount.
- Retain the sequence cursor, previous eligible timestamp, and accepted-observation counter throughout the run. Window history can be empty even when a previous session exists.
- Namespace all state by `run_id`; preserve it for resume and remove it only through deliberate completed-run cleanup. Bound total pending-inbox storage and pause ingestion before exceeding its configured limit.

These are starting hypotheses, not tuned values. Inspect history coverage before selecting windows. Preserve the baseline snapshot features, including its current `noise_*` columns, for a fair comparison; do not add histories for noise without evidence.

## 3. Ordering, time, and data-quality contract

Add `account_seq`, a consecutive per-account sequence assigned deterministically by the producer in source-record order. On producer resume, reconstruct sequence counters while scanning the source prefix; do not restart them at 1. Include account identity/sequence in transport metadata as well as the envelope.

Process each account in sequence order, independently of AMQP redelivery or Kafka replay order. A sequence gap must be buffered durably and reported; do not skip it after a wall-clock timeout. Gap timeouts may alert or block a run, but cannot change feature values.

| Condition | Initial policy |
| --- | --- |
| First eligible session with valid account/time | Previous-session/window counts are 0; previous-value and rolling statistics are missing; set cold-start indicators and use the stateful artifact's cold-start handling. |
| Valid timestamp newer than the account's previous eligible timestamp | Read prior history, derive features, then append valid observed fields. |
| Missing/invalid timestamp, or timestamp not strictly newer | Flag the record; historical features missing; score with supported fallbacks and do not append an observation. |
| Missing account_id | Snapshot-only/cold-history scoring with a flag; do not create a shared anonymous-account history. |
| Recoverable numeric/sensor/permission error | Keep valid observed fields; exclude invalid values from their historical statistics. |
| Duplicate event with identical payload | Reuse the existing inbox/outcome; never append history twice. |
| Same identity with a different payload | Record a conflict and block for inspection; do not overwrite state or scores. |
| Rejected record with a known account sequence | Persist rejection and advance the sequence cursor without appending an observation, so later events are not permanently blocked. |
| Invalid identity metadata prevents identifying a sequence slot | Quarantine with available source identity; report unresolved gaps rather than inventing a state update. |

Cold starts and insufficient observations are supported missingness and do not automatically imply scored_degraded. Malformed, late, or truncated-history inputs receive explicit quality flags and degraded status when scored; unresolved ordering/model failures remain pending or blocked. Counts are missing, rather than 0, when account/time information makes the relevant window unknowable.

The initial late-event policy intentionally favors deterministic, low-latency scoring over correcting history retrospectively. It does not promise order-independent scores for arbitrary out-of-order data.

Use original UTC `event_ts` for feature windows; replay speed and processing time must not change features. Do not implement a 24-hour feature window using a 24-hour wall-clock TTL. Flink state TTL and event-time feature semantics must be evaluated separately; consult [Flink state management](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/).

No watermark wait is required for this strict-order MVP. If later accepting reordered events, first specify allowed lateness, buffering, watermark/idleness behavior, and whether published scores can be revised. Include the additional wait in the latency budget and reproduce that policy offline.

## 4. Offline construction and evaluation

1. Build a dependency-light observation parser and pure history builder shared by offline replay and both online adapters. Reuse field-validation rules; do not create inconsistent copies of parsing logic.
2. For training snapshots, replay each account chronologically with a deterministic session-ID tie-break. Equal timestamps still follow the strict timestamp policy above. Invalid timestamps receive cold/missing history and never update observations.
3. For recorded streams and late-event fixtures, replay the defined source/account sequence; do not sort late events away before testing. Record the ordering policy in the run manifest.
4. Build each row from prior observations, then update history. Never use current values in their own historical aggregates, future rows, labels, or full-file account totals.
5. Fit imputers/scalers/classifiers only on each training fold. Validation accounts start with empty state and accumulate their own earlier, unlabelled observations; never carry training-account state into validation.
6. Compare the same Logistic Regression baseline using development `StratifiedGroupKFold`, then add a chronological development split for future sessions of known accounts. For the latter, initialize validation history from allowed earlier training observations, without labels or future data.
7. Run feature-group ablations before combinations. Report AP, precision/recall at a common reference threshold, false alerts, and cold/warm results. Any threshold tuning uses development data only.

Report per-account results and uncertainty at account level, because positive sessions concentrate in a small number of accounts. More sessions from the same few accounts are not equivalent to more independent positive accounts.

Reserve internal-test comparison until selection is complete, while disclosing its previous exposure. Unlabelled stream outputs can establish feature/score parity and operational correctness, not detection-quality gains. New, untouched labelled data is needed for a stronger generalization claim.

## 5. Option A: RabbitMQ + Python + SQLite stateful MVP

```mermaid
flowchart LR
    P[CSV producer with account sequence] --> Q[RabbitMQ]
    Q --> I[Validate and persist durable inbox]
    I --> A[ACK input after inbox commit]
    I --> D[Ordered single-worker dispatcher]
    D --> H[Shared snapshot and history builder]
    H --> M[Stateful model artifact]
    M --> T[Atomic outcome and state commit]
    T --> O[Scores and reports]
```

Use one Python service with one scoring writer and one `stateful_results.sqlite` database containing:

| Table | Minimum contents |
| --- | --- |
| runs | Dataset/model checksums, ordering/history schema, windows, limits, and expected counts. |
| inbox | Unique run/event identity, payload checksum, raw payload, account sequence, receipt time, and pending/terminal status. |
| account_state | Key (run_id, account_id), state version, next expected sequence, last eligible timestamp, bounded observations/timestamps, counters, and truncation metadata. |
| outcomes | Existing score/rejection fields plus historical features or their checksum, history schema, prior state version, and quality flags. |
| conflicts | Identity, conflicting checksums, and bounded diagnostics. |

The inbox makes reordered delivery recoverable without holding every future message unacknowledged and exhausting prefetch. **This changes the baseline ACK boundary:** ingestion may ACK after the input is durably stored, before a score exists. The durable inbox must therefore be recovered and drained after restart; an empty RabbitMQ queue does not mean the run is complete.

Ingestion validates identity and limits, commits a new inbox record with synchronous durability, then ACKs. Identical redelivery is a cache hit. If storage is unavailable or the inbox reaches its cap, stop accepting/ACKing more input and expose backpressure.

Size the reorder buffer against the producer's in-flight window and consumer prefetch. A missing sequence at producer EOF or a full buffer blocking gap recovery is an explicit incomplete/blocked condition requiring repair; never report the run as drained or silently discard future events.

The dispatcher selects only the next expected event for an account:

1. Read the prior account state and derive snapshot/history features.
2. Predict with the fixed stateful artifact, validating schema and finite score.
3. In one transaction, write the outcome, update account history/cursor/version, and mark the inbox event terminal.
4. On failure before commit, leave both prior state and the pending event unchanged; restart retries from them.

Rejected records with known sequence slots commit a rejection and cursor advance without adding observations. Model/runtime errors block scoring; they are not converted into input rejection. Use `DELETE` journal mode, `synchronous=FULL`, and bounded lock retry initially, consistent with the baseline.

Outcome and account-state updates must share the same SQLite transaction/database. Producer checkpoints remain separate; idempotent admission handles uncertain publication. Keep one writer for this MVP. Adding arbitrary competing consumers without account ownership and revised storage is not a safe scaling strategy.

## 6. Option B: Kafka + Apache Flink with managed account state

```mermaid
flowchart LR
    P[CSV producer] --> R[RabbitMQ ingress]
    R --> B[Optional AMQP-to-Kafka bridge]
    B --> K[Kafka raw-session log]
    K --> F[Flink keyed history enrichment]
    F --> E[Kafka enriched-session log]
    E --> S[Python scoring consumer group]
    S --> DB[Idempotent PostgreSQL outcomes]
    C[Durable Flink checkpoints] --- F
```

For a standalone comparison, publish directly to Kafka and omit RabbitMQ/bridge. For continuity with the existing producer, retain RabbitMQ at ingress and use the bridge. Flink is the added processing framework; Kafka supplies replayable input and output logs.

Flink is selected for keyed state ownership, checkpoint recovery, and parallel execution across accounts. It is not expected to improve model quality or speed up the existing snapshot preprocessing automatically.

### Connector and runtime decision

Do not assume a current Flink release can directly consume RabbitMQ with the legacy connector. As reviewed on 2026-12-07, the official download matrix lists RabbitMQ connector 3.0.1 for Flink 1.16.x/1.17.x. Verify release compatibility before choosing dependencies; this draft therefore uses the Kafka path instead. [Apache Flink connector compatibility](https://flink.apache.org/downloads/).

A compatibility spike must pin the Flink/PyFlink runtime, compatible Kafka connector JAR, Java runtime, Kafka image, and image digests. Keep history enrichment dependency-light and isolate it from the Python 3.12 ML-serving image; do not assume PyFlink's dependency constraints accept the existing ML lock unchanged.

### Processing and consistency

- **Bridge, if used:** publish to Kafka with broker acknowledgment before ACKing RabbitMQ. A crash between those steps can publish a logical duplicate; Kafka producer idempotence alone does not eliminate duplicates across bridge restarts.
- **Partitioning:** key Kafka input by (run_id, account_id), use stable account sequences, and keep partition count fixed during a run. An account must have one ordered logical history. Flink `keyBy` uses the same key and owns its managed state.
- **Validation/deduplication:** maintain sequence cursors and bounded pending events in managed state. Deduplicate before changing history. Do not expire deduplication knowledge while a run can still resume; old duplicates must not become fresh observations.
- **Enrichment:** Flink builds historical features from prior observed state and emits an immutable enriched record containing raw snapshot fields, history features/checksum, schema version, event identity, and assigned model checksum. Scoring does not reread mutable account state.
- **Checkpoint boundary:** checkpoint source positions, ordering/deduplication state, and account history together. Use durable external checkpoint storage; local named volumes only protect against process/container restart while their disk survives.
- **Enriched output:** enable checkpointing and a transactional Kafka sink with `EXACTLY_ONCE`; scoring consumers use `read_committed`. This coordinates state recovery with visible enriched records. It does not automatically make PostgreSQL writes exactly-once. [Flink checkpointing](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/checkpointing/) and [Kafka sink guarantees](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/).
- **Python scoring:** load the compatible stateful artifact before consuming enriched records, commit an idempotent database outcome, then commit the Kafka offset. Crash after database commit but before offset commit reuses the existing outcome. If scoring is blocked, enriched records remain in Kafka and consumer lag grows.
- **Model independence:** history depends on valid observations, not previous scores. Flink may enrich later observations while downstream scoring waits, provided its feature outputs and state recover together and the enriched log is retained.

Records without a valid account key bypass account-state mutation and receive cold/missing historical features. They must not share a synthetic anonymous-account history.

Isolate raw/enriched topics, consumer groups, transactional-ID prefixes, and checkpoint directories by experiment/run. Retention must cover the supported outage and resume horizon; do not remove logs/checkpoints while dependent scores remain pending. Preserve historical business timestamps in the payload and keep replay-log retention separate from the feature-window clock.

Keep model inference outside Flink initially: this preserves the ML runtime and avoids treating Python UDF dependencies or external model calls as part of Flink's managed-state transaction. Stateful training still needs an artifact accepting both snapshot and historical features.

Start with parallelism 1 and a heap state backend with durable checkpoints; compare a disk-backed backend only if measured state size requires it. Increase parallelism by key ownership and restore from a compatible checkpoint/savepoint. A single hot account remains sequential; more workers do not remove that constraint.

Use a provisional 1-second checkpoint interval, one concurrent checkpoint, and a 60-second checkpoint timeout for the compatibility experiment. Transactional Kafka output becomes visible after checkpoint commit, adding latency; **the baseline E2E p95 <500 ms target is not automatically preserved**. Measure checkpoint/publication delay before deciding whether shorter checkpoints or a different delivery/latency trade-off are appropriate.

## 7. Architecture trade-offs

| Dimension | Option A: RabbitMQ + Python | Option B: Kafka + Flink |
| --- | --- | --- |
| State ownership | Application-managed SQLite transactions | Flink-managed keyed state and checkpoints |
| Ordering | Durable inbox and explicit per-account sequence dispatcher | Partitioned input plus keyed sequence/deduplication state |
| Replay | RabbitMQ redelivery and durable inbox/source replay | Kafka retention and source-position checkpoint recovery |
| Result consistency | Outcome/history/inbox transition in one SQLite transaction | State/enriched-log checkpoint consistency, then idempotent external scoring writes |
| Scaling | One writer initially; later account ownership/storage redesign | Keyed operator parallelism and a scoring consumer group; hot keys still limit scaling |
| Operational cost | Closest to the existing assignment deployment | More services, connector/runtime compatibility, checkpoint and log operations |
| Latency | No checkpoint-publication wait, but database and Python overhead | Adds enrichment/transport and potentially checkpoint visibility delay |
| Appropriate next step | Establish historical-feature value cheaply | Test framework recovery/scaling after the model benefit is established |

A single-node RabbitMQ/Kafka/database/checkpoint-volume setup is a development environment, not multi-host HA. Keep the stateful services in separate Compose projects/volumes from the delivered baseline.

## 8. Artifact, interface, and deployment changes

The existing artifact's fixed feature schema cannot consume history merely by adding columns. Train and export a separate candidate under `artifacts/stateful/`; do not overwrite `artifacts/model.joblib` during this experiment.

Its manifest must include model checksum, snapshot/history schemas, feature order, window boundaries, valid-observation rules, minimum counts, capacity/fallback policy, ordering policy, and runtime/source checksums. Include a multi-event smoke fixture with expected state transitions and cold/warm scores.

Define the shared builder as a pure operation:

```text
build_history_features(observation, prior_state, event_ts, config)
    -> history_features, candidate_next_state, quality_flags
```

Transport adapters own admission, ordering, transactions, and checkpoints. The builder must not read databases, wall-clock time, labels, or model predictions. Offline replay and both backends must produce matching features and scores for the same ordered observations.

Proposed modules include a shared observation/history builder, an offline replay adapter, a SQLite stateful dispatcher, and a Flink enrichment adapter. Refactoring shared parsers must preserve baseline behavior and pass artifact checksum/smoke checks.

Proposed future commands, **not existing Make targets**:

```sh
make stateful-check BACKEND=rabbitmq
make stateful-demo BACKEND=rabbitmq RUN_ID=stateful-rmq-001
make stateful-demo BACKEND=flink RUN_ID=stateful-flink-001
make stateful-verify RUN_ID=stateful-rmq-001
```

Docker must supply framework/Java dependencies; the host should still need only the documented Docker prerequisites. Option A starts from the current 2 vCPU/4 GiB target budget. Option B needs its own measured budget; 4 vCPU/8 GiB is an initial experiment allocation, not a certified minimum or a performance claim. Publish per-service quotas and actual runtime metadata before benchmarking.

## 9. Observability and failure handling

Add timings for admission/inbox commit, sequence waiting, state read, history construction, snapshot preprocessing, prediction, outcome/state commit, checkpoint visibility, and final sink visibility. E2E ends when the final score is durably visible, not when enrichment alone finishes.

Track cold/warm proportions, history sizes, valid counts, truncation/late-event flags, sequence gaps, state versions, duplicate admissions, inbox depth, Kafka lag, checkpoint age/duration/failures, CPU throttling, and disk I/O. Resource limits must come from the actual worker/operator containers; the reporting container's cgroup is not worker metadata.

| Failure | Required behavior |
| --- | --- |
| Crash after inbox commit before RabbitMQ ACK | Redelivery finds the durable inbox entry; no second history update. |
| Crash during Option A scoring before final transaction commit | Retry the pending event using unchanged prior state. |
| Crash after Option A final commit | Reuse outcome; state/cursor cannot advance twice. |
| Bridge crash after Kafka acknowledgment before RabbitMQ ACK | Flink deduplication handles the repeated logical event. |
| Flink crash before/after a checkpoint | Restore compatible input positions and state; no extra logical history update or inconsistent visible enrichment. |
| Scorer crash after PostgreSQL commit before Kafka offset commit | Idempotent outcome lookup prevents duplicate writes. |
| Missing model, state schema mismatch, or unavailable state storage | Block the affected stage, retain durable input, and expose readiness failure. |
| Slow downstream or full storage | Apply bounded buffering/backpressure; do not drop history, events, or old outcomes silently. |

Keep baseline predict/worker latency targets as a reference for Option A. Report Option B's checkpoint and extra-hop costs explicitly. Compare throughput under equal resource budgets where feasible; otherwise disclose the different allocations rather than attributing gains solely to the framework.

## 10. Acceptance fixtures

| Test | Required result |
| --- | --- |
| First session and fewer than three valid historical values | Correct cold/missing indicators; no fabricated rolling statistics. |
| Perturb current measured values or append future rows | Prior-only aggregates exclude the current row; earlier outputs do not change. Current-minus-history features may legitimately change with current values. |
| Same-account sequence gap and redelivery | Later sequence waits durably, resumes when the gap resolves, and updates once. |
| Missing/equal/older timestamp and partial malformed fields | Exact documented fallback/cursor policy; later valid sessions still progress. |
| History cap and 24-hour boundary | Correct inclusive lower/exclusive upper boundaries and explicit incomplete-window flags. |
| Identical inputs under timestamp/fixed/burst/immediate replay | Same history features and scores; only operational timings differ. |
| Offline replay versus each online adapter | Equal feature/flag/state transitions; score difference no greater than 1e-6. |
| Duplicate identity with changed payload | Conflict is visible; no overwrite or second state update. |
| Every crash boundary in section 9 | Complete reconciliation after recovery; no duplicate logical history update. |
| Framework rescale and artifact/schema change | Restore supported state through a tested migration or start an explicitly new run; never silently reuse incompatible state. |
| Sustained fixed load and overload | Report actual admitted/processed rates, backlog/state growth, latency percentiles, CPU/RAM, and recovery time. |
| Fresh checkout on amd64 and arm64 | Separate artifacts, pinned dependencies, and documented commands reproduce the selected backend without retraining. |

Reconcile unique inputs against scored, scored_degraded, rejected, and pending outcomes. Pending includes durable-inbox and enriched-log records awaiting final scores. Empty queues or successful checkpoints alone do not prove scoring completion.

## 11. Experiment sequence and promotion gates

1. **History-coverage EDA:** measure per-account counts, timestamp quality, inter-session gaps, and usable observations for every candidate window. All original assignment/data files remain read-only.
2. **Offline reference:** implement the pure builder, cold/late/capacity policies, fixtures, and history-schema manifest.
3. **Model ablations:** compare snapshot-only and historical groups using the same splits; require gains across accounts/folds, not only a few positive accounts.
4. **Option A prototype:** implement durable admission and atomic state/outcome transitions, then verify replay-mode parity and crash recovery.
5. **Option B compatibility spike:** pin compatible images/connectors/runtime, verify transactional enrichment and read_committed behavior, then run the same fixtures and data through Flink.
6. **Promotion review:** compare detection quality, tail latency, recovery, state size, and operating cost. Deliver a stateful artifact only after reproducible gains and correctness checks; retain the stateless fallback as a separately versioned deployment.

Before implementation is considered runnable, resolve the exact framework/connector lock, service quotas, inbox/checkpoint/log retention, schema migration procedure, and the supported host/CPU matrix. Broader out-of-order event correction and production HA remain explicit follow-up work.
