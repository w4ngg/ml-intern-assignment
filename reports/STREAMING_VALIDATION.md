# Streaming pipeline validation

Validation date: 2026-12-06. The **CSV → real RabbitMQ → one scoring worker → SQLite → export** flow ran successfully. The Compose startup sequence on the current Docker Desktop host has not been confirmed successful; not every acceptance criterion in the spec should be considered passed.

## Environment and method

- Docker Desktop 4.74.0, Engine 29.4.3, Compose 5.1.4; the arm64 Docker VM was allocated 10 CPUs and approximately 8 GiB RAM.
- Python 3.12.13, SQLite 3.40.1; dependencies are pinned in `requirements-runtime.lock`.
- The Python base image and RabbitMQ 4.2.1 Alpine are pinned by digest in Dockerfiles. Building, testing, and streaming do not retrain the model.
- Native arm64 and emulated amd64 both built the app image and passed **28 tests**: 20 unit/regression tests and 8 integration tests with real RabbitMQ. Final test durations were approximately 35.5 seconds and 160.9 seconds, respectively.
- Validation uses `tests/Dockerfile.integration`: RabbitMQ and producer/worker subprocesses run in one BuildKit network namespace; the app uses a Debian root filesystem through `chroot`. AMQP is not mocked.

The measurements below **do not apply Compose quotas**. Some runs may have competed for resources with emulated amd64 validation. Runtime reports have null `cpu_quota` and `memory_limit`; these results do not certify a 2 vCPU/4 GiB configuration or throughput on every machine.

Report and metadata snapshots are saved in [streaming_validation.json](streaming_validation.json). Full CSVs and telemetry are generated under `outputs/` and are not intended for commit.

## Data and score results

| Run | Input | scored | scored_degraded | rejected | pending |
| --- | ---: | ---: | ---: | ---: | ---: |
| `full-immediate` | 4,430 | 4,422 | 8 | 0 | 0 |
| `broker-restart` | 4,430 | 4,422 | 8 | 0 | 0 |
| `load-10`, `load-50`, `load-100` — each run | 500 | 500 | 0 | 0 | 0 |
| `amd64-small` | 200 | 200 | 0 | 0 | 0 |

Both full-file runs reached producer checkpoint 4,430, producer_complete=true, and 4,430 unique session_id values. Maximum absolute difference from offline batch scores using the same raw input/parser/artifact was **5.551115123125783e-16**, below 1e-6. The 200-record amd64 run had a maximum difference of 3.3306690738754696e-16.

All eight degraded records were scored: two missing timestamps, two truncated sensor JSON payloads, two handshake `N/A` values, and two retry `-` values. Invalid fields received fallbacks and quality flags. Supported battery/sensor-consistency missingness does not itself make a record degraded.

Outputs for inspection:

```text
outputs/build-validation/full-immediate/scores.csv
outputs/build-validation/full-immediate/report.json
outputs/build-validation/full-immediate/runtime.json
outputs/build-validation/full-immediate/telemetry.jsonl
outputs/build-validation/broker-restart/
outputs/build-validation/load-10/
outputs/build-validation/load-50/
outputs/build-validation/load-100/
outputs/amd64-validation/amd64-small/
```

## Latency and load

Scoring latency excludes 50 warm-up samples and duplicate deliveries. E2E runs from the producer envelope's ingested_at to **after SQLite commit returns**, including delivery waiting time. Historical event timestamps are used only for features and replay scheduling. Stage percentiles cannot be added directly to obtain an overall percentile.

| arm64 run | Processed records/s | Worker p95, ms | E2E p95, ms |
| --- | ---: | ---: | ---: |
| Fixed 10/s, 500 records | 10.02 | 18.98 | 21.85 |
| Fixed 50/s, 500 records | 49.99 | 11.15 | 12.41 |
| Fixed 100/s, 500 records | 100.06 | 11.30 | 111.71 |
| Immediate, full file | 139.16 | 8.69 | 24,777.21 |
| Fixed 100/s, full file, broker interrupted mid-run | 90.07 | 13.04 | 4,724.09 |

In the fixed 100/s run, predict p95 was approximately 0.202 ms. Immediate publication outpaced draining, so backlog increased E2E latency. The broker-interruption run includes outage and recovery time. These are finite-duration measurements, not evidence of long-term sustainable throughput under target quotas.

The native worker reported peak RSS of approximately 158.2 MiB in the last saved heartbeat of the immediate run; this is neither total system RAM nor a separate artifact-loading peak measurement. On emulated amd64, the 200-record run processed approximately 8.11 records/s with worker p95 of 140.85 ms: this confirms execution compatibility and should not be used for native SLA comparison.

## Validated failure recovery

The eight integration tests ran on both architectures and cover:

- Valid → recoverable malformed → rejected → valid; the worker remains alive after EOF, and resuming a completed run adds no outcomes.
- Worker crash before commit: redelivery and complete results.
- Worker crash after commit before ACK: redelivery reuses the stored outcome, without duplicate scoring/writes.
- Producer crash after publish confirmation before checkpoint: resume without input loss.
- Missing model: no consumption or fabricated scores; restoring the artifact allows recovery.
- Temporary SQLite exclusive lock: no input rejection; processing continues after unlocking.
- Full small queue: publication is rejected and retried; starting the worker drains all data.
- Oversized message: rejection persists before ACK; producer crash/resume creates no duplicate rejection.

In addition, the full-file `broker-restart` run calls `rabbitmqctl stop_app`, waits two seconds, then calls `start_app` while producer/worker processes are active. It finishes with all 4,430 outcomes, one duplicate delivery, and two retry events recorded in telemetry. This restarts the broker application within the same filesystem; container kills, host reboots, and disk/volume loss have not been validated.

## Remaining acceptance gaps

| Spec criterion | Evidence status |
| --- | --- |
| T01 — full file with accelerated timestamps | Full-file counts/parity passed in immediate and fixed modes; the full default timestamp schedule of about 8 minutes 38 seconds has not run. Replay-clock behavior has unit tests. |
| T02, T03, T03a, T03b | Parity, fallbacks, input limits, rejection, and continuation to later records validated. |
| T04 | Checksum/runtime/schema/smoke guards exist; invalid models and missing → restored recovery tested. Not every dependency/schema mismatch variant has been fault-injected separately. |
| T05 | Crashes before commit and after commit before ACK validated. |
| T06 | Checkpoint gaps and crash after confirmation before checkpoint validated; kills at every point in the pending-confirm window have not been tested. |
| T07 | Full-file stop_app/start_app validated; container restart with a named volume still needs Compose validation. |
| T08 | Temporary sink lock validated; disk-full/filesystem-loss scenarios not simulated. |
| T09 | Small queue and drain after backpressure validated; long-term RSS under continuous overload not measured. |
| T10 | Fixed 10/50/100 and immediate measured; burst and long-duration target-quota benchmarks remain. |
| T11 | EOF, SIGTERM in the harness, export, and completed-run resume validated; this lifecycle has not been confirmed through Compose on the host. |
| T12 — fresh checkout/volumes, 2 vCPU/4 GiB | **Acceptance evidence incomplete**: normal container startup remains stuck in `Created` on the current Docker Desktop host. |

Docker builds, pulls, and Compose configuration validation work. However, newly created service containers, including minimal probes outside the app, remained in `Created` before process startup. The cause is unknown. BuildKit validation does not replace Compose networking, bind/named-volume, healthcheck, restart-policy, or resource-quota validation. Docker Desktop was not restarted because unrelated containers were running.

## Reproduction

When Docker can start containers normally, follow the complete sequence in [README](../README.md), then run integration tests:

```sh
make init
make build
make check
make up
make replay RUN_ID=demo-001
make wait RUN_ID=demo-001
make export RUN_ID=demo-001
make report RUN_ID=demo-001
make verify RUN_ID=demo-001
make test-integration
```

Run isolated BuildKit validation to export reports like the arm64 runs above:

```sh
make init
make test-build
```

`make test-build` uses the default app image `session-scoring:local`; if APP_IMAGE changes, pass the same value with `--build-arg APP_IMAGE=...` when invoking Dockerfile.integration directly. BuildKit can reuse cached test layers when source/image inputs are unchanged. To force tests to rerun, add `--no-cache` to the validation `docker build` command. The completed amd64 validation used 28 tests and a 200-record subset; the public harness defaults to the full native suite and has no separate target reproducing this amd64 subset.

## Input integrity

SHA-256 values were unchanged before and after implementation:

```text
ASSIGNMENT.md       66443c1eef79dfddd73a9980b3e8ed8e084cdd82b7b735fcd7a9cdae3a24145f
sessions_train.csv  2cb1b464d706010b75d61e134142b4140bd9797a2f221c13231a9257a070d853
stream_sessions.csv 3174f7b50fad612fbb3a52da7bb48f5746154d9fd6e123631cda5b2e6f221483
model.joblib        84289ee3fc2c1e1a769ae4390675e154bec90d252b9e5097d4591b0aa8f64349
```

The manifest was updated with shared-parser checksums and the validation policy; model weights were preserved. Regression comparison before/after parser guards on the full training and stream files showed a maximum score difference of 0.
