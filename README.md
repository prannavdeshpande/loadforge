# LoadForge

**A distributed, open-loop load-testing platform for Go services**

LoadForge measures a stalled server honestly instead of hiding the stall. Requests are released at fixed intended times; latency is calculated from that schedule, even when responses arrive late.

<p align="center">
  <img src="https://readme-typing-svg.demolab.com?font=Fira+Code&pause=900&color=58A6FF&center=true&vCenter=true&width=760&lines=PREPARE+%E2%86%92+START+%E2%86%92+GENERATE+%E2%86%92+MERGE+%E2%86%92+VERDICT;Open-loop+scheduling+preserves+real+latency;Postgres+records+truth+%7C+Redis+coordinates+%7C+NATS+commands+%7C+Kafka+metrics" alt="LoadForge architecture animation" />
</p>

<p align="center">
  <img alt="Go" src="https://img.shields.io/badge/Go-1.27-58A6FF?logo=go&logoColor=white" />
  <img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white" />
  <img alt="Redis" src="https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white" />
  <img alt="NATS" src="https://img.shields.io/badge/NATS-2.14-27AAE1" />
  <img alt="Kafka" src="https://img.shields.io/badge/Kafka-3.8-231F20?logo=apachekafka&logoColor=white" />
</p>

---

## Why LoadForge?

A closed-loop generator waits for a response before sending the next request. When the target stalls, it automatically reduces request volume and can hide coordinated omission: the results appear faster because the generator stopped sending work.

LoadForge uses an **open-loop schedule**:

```text
intended send time:  t0, t0 + 1/r, t0 + 2/r, t0 + 3/r, ...
latency:             completion time - intended send time
```

- It sends requests regardless of outstanding responses.
- It records dispatch lag separately as generator health.
- It uses HDR histograms instead of storing individual samples.
- It derives one of three final verdicts: `VALID`, `DEGRADED`, or `INVALID`.

## Quick Start

Requires Go 1.27.5+, Docker, and Docker Compose.

```bash
# Start Postgres, Redis, NATS, and Kafka
docker compose -f deploy/compose/docker-compose.yml up -d --wait

# Create the snapshot topic
docker compose -f deploy/compose/docker-compose.yml exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
  --create --if-not-exists --topic loadforge.hdr.snapshots \
  --partitions 12 --replication-factor 1
```

Build and run the four services in separate terminals:

```bash
go run ./cmd/controlplane \
  -listen :8090 \
  -max-rate-per-worker 5000 \
  -max-total-rate 50000 \
  -max-duration 1h \
  -max-workers 50

go run ./cmd/worker -id w1 -max-rate 5000
go run ./cmd/worker -id w2 -max-rate 5000
go run ./cmd/aggregator
go run ./cmd/calibrate serve -addr :8080 -latency 1ms
```

Create a run:

```bash
curl -X POST http://localhost:8090/runs \
  -H 'Content-Type: application/json' \
  -d '{
    "workers": ["w1", "w2"],
    "method": "GET",
    "target_url": "http://localhost:8080",
    "rate_per_worker": 100,
    "duration_ms": 10000,
    "max_in_flight": 1000,
    "queue_depth": 10000,
    "request_timeout_ms": 2000,
    "drain_timeout_ms": 5000
  }'
```

Stop a running test or inspect its result:

```bash
curl -X POST http://localhost:8090/runs/RUN_ID/stop
curl http://localhost:8090/runs/RUN_ID
curl http://localhost:8090/runs/RUN_ID/live
```

For a Stall example:

```bash
curl -X POST 'localhost:8080/_stall?d=2s'
```

Stop the local infrastructure:

```bash
docker compose -f deploy/compose/docker-compose.yml down -v --remove-orphans
```

---

## Architecture

```mermaid
flowchart LR
    User[("👤 API / CLI")] --> CP["🧭 Control Plane"]

    subgraph "Durable Coordination"
        CP --> PG[("🗄️ PostgreSQL<br/>Runs, events, results")]
        CP --> Redis[("⚡ Redis<br/>Leases + live progress")]
    end

    CP -->|"NATS: PREPARE / START / RATE / STOP"| W1["⚙️ Worker 1"]
    CP -->|"NATS: PREPARE / START / RATE / STOP"| W2["⚙️ Worker 2"]
    CP -->|"NATS: PREPARE / START / RATE / STOP"| WN["⚙️ Worker N"]

    W1 -->|"Open-loop HTTP load"| Target["🎯 Target System"]
    W2 -->|"Open-loop HTTP load"| Target
    WN -->|"Open-loop HTTP load"| Target

    W1 -->|"HDR snapshots / sec"| Kafka[["📨 Kafka<br/>loadforge.hdr.snapshots"]]
    W2 -->|"HDR snapshots / sec"| Kafka
    WN -->|"HDR snapshots / sec"| Kafka

    Kafka --> Agg["📊 Aggregator"]
    Agg --> PG
    Agg --> Redis
    Cal["🧪 Calibrator"] -->|"Capacity profile"| W1
    Cal -->|"Capacity profile"| W2
    Cal --> PG
```

### Animated Request and Run Flow

The GitHub-rendered Mermaid diagram is intentionally simple and animated by its sequence:

```mermaid
sequenceDiagram
    autonumber
    actor API
    participant CP as Control Plane
    participant Redis
    participant PG as PostgreSQL
    participant W as Workers
    participant Kafka
    participant Agg as Aggregator

    API->>CP: POST /runs
    CP->>PG: Next fence token
    CP->>Redis: Acquire fenced lease
    CP->>W: PREPARE
    W-->>CP: ACK / capacity
    CP->>W: Clock probes
    W-->>CP: Clock offset
    CP->>W: START at t0
    W-->>CP: Armed ACK

    loop Every worker interval
        W->>W: Release requests on t0 + i/r
        W->>W: Record latency and dispatch lag
        W-->>Kafka: Publish HDR snapshot
    end

    CP->>W: STOP
    W-->>Kafka: Publish final snapshot
    W-->>CP: ACK final sequence
    Kafka-->>Agg: Consume snapshots
    Agg->>PG: Merge seconds + write result
    CP->>PG: Compute verdict
    PG-->>API: GET /runs/{id}
```

### Component responsibilities

| Component | Responsibility | External dependencies |
|---|---|---|
| **Control Plane** | Creates runs, coordinates barriers and workers, owns the state machine, publishes commands, and computes the verdict | PostgreSQL, Redis, NATS |
| **Workers** | Execute open-loop schedules, calculate latency, enforce local safety, and publish one HDR snapshot per second | NATS, Kafka, target HTTP service |
| **Aggregator** | Ingests at-least-once Kafka records, deduplicates snapshots, merges histograms, publishes progress, and writes final results | Kafka, PostgreSQL, optional Redis |
| **Calibrator** | Measures host jitter and maximum valid sustained request capacity | Engine, in-process or external stub target, optional PostgreSQL |
| **PostgreSQL** | Durable system of record for runs, workers, events, snapshots, migrations, calibration profiles, and results | - |
| **Redis** | Ephemeral leases and live progress only; deliberately not persisted | - |
| **NATS** | Fast control-plane commands, acknowledgements, heartbeats, and clock probes | - |
| **Kafka** | At-least-once delivery of per-worker, per-second HDR snapshots | - |

---

## Open-loop timing

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PREPARING: lease acquired
    PREPARING --> READY: workers + clocks OK
    READY --> RUNNING: START barrier
    RUNNING --> STOPPING: duration elapsed or stop requested
    STOPPING --> COMPLETED: final snapshots + verdict
    PENDING --> ABORTED
    PREPARING --> ABORTED
    READY --> ABORTED
    RUNNING --> ABORTED
    STOPPING --> ABORTED
    COMPLETED --> [*]
    ABORTED --> [*]
```

For a target rate `r` and a start time `t0`, request `i` is scheduled at:

```text
ti = t0 + i / r
```

At completion time `tc`, the latency is `tc - ti`, not `tc - actual_dispatch_time`. This preserves stall latency even when the generator dispatches late or behind schedule.

### Safety and correctness

- **Fencing tokens:** monotonically increase in PostgreSQL and prevent stale controllers from writing.
- **Redis leases:** a controller renews every 3 seconds and workers stop on a dead-man timeout.
- **State transitions:** PostgreSQL transactions check legal state changes and fencing tokens.
- **At-least-once Kafka:** PostgreSQL deduplicates snapshots by `(run_id, worker_id, seq)`.
- **Snapshot continuity:** every worker stream must contain contiguous sequence numbers.
- **Protocol versions:** snapshot payloads must be version 3 and use a fixed HDR histogram range.
- **No raw samples:** only compressed HDR histograms and counters leave a worker.

---

## Repository structure

```text
loadforge/
├── cmd/                   Executable entry points
├── deploy/
│   ├── ci/                Jenkins host diagnostics
│   └── compose/           Local infrastructure stack
├── docs/                  Detailed implementation design
├── internal/              Reusable implementation packages
├── Dockerfile             Multi-stage service image
├── Jenkinsfile            Unit, integration, lint, and image pipeline
├── go.mod / go.sum        Go dependencies
├── CLAUDE.md              Agent and developer invariants
└── .golangci.yml          Linter configuration
```

## File and folder guide

### Root files

| File | Purpose |
|---|---|
| `.gitignore` | Excludes local `bin/`, test `reports/`, and `.cache/` directories. |
| `.golangci.yml` | Enables error, vet, staticcheck, assignment, unused-code, security, body-close, and context linters. |
| `CLAUDE.md` | Development rules: open-loop timing, fencing, Postgres/Redis roles, testing, CI, and verdict invariants. |
| `Dockerfile` | Builds one of `controlplane`, `worker`, `aggregator`, or `calibrate` with a scratch-capable distroless runtime. |
| `Jenkinsfile` | Jenkins CI pipeline with branch checkout, linting, race tests, integration Compose tests, and container image publishing. |
| `go.mod` | Go module name and direct/indirect dependencies. |
| `go.sum` | Pinned dependency checksums. |
| `docs/design.md` | Authoritative system design, protocol, data model, safety, and verdict specification. |

### `cmd/`

All files in this folder are executable `main` packages. Their main responsibility is flag/environment parsing and dependency wiring; implementation logic belongs in `internal/`.

| File | Purpose |
|---|---|
| `cmd/controlplane/main.go` | Starts the HTTP control-plane server, PostgreSQL migrations, Redis coordination, NATS, leases, and run limits. |
| `cmd/worker/main.go` | Starts a worker, optionally loads a calibration profile, connects Kafka/NATS, publishes heartbeats, and handles shutdown. |
| `cmd/aggregator/main.go` | Starts Kafka consumption and merge/finalization loops, with PostgreSQL and optional Redis progress. |
| `cmd/calibrate/main.go` | Provides `calibrate run` for capacity/jitter measurement and `calibrate serve` for a configurable stallable HTTP target. |

### `internal/controlplane/`

The control-plane HTTP API, run lifecycle, worker registry, lease renewal, fan-out commands, clock probing, and orphan recovery.

| File | Purpose |
|---|---|
| `api.go` | HTTP routes and JSON views for creating runs, stopping runs, reading state/results, and reading live progress. |
| `api_test.go` | API request/response behavior tests. |
| `clock.go` | Clock-offset measurement and clock-probe handling. |
| `clock_test.go` | Unit coverage for clock calculations and probes. |
| `clock_integration_test.go` | PostgreSQL/NATS-backed clock integration coverage. |
| `config.go` | Default control-plane timing, heartbeat, retry, and run configuration. |
| `controller.go` | Controller lifecycle, run drivers, heartbeat and shutdown ownership. |
| `controller_test.go` | Controller behavior and state-transition tests. |
| `contract_test.go` | Protocol/API contract assertions shared across tests. |
| `cpu_integration_test.go` | Control-plane CPU/verdict integration coverage. |
| `deps.go` | Interfaces for store, NATS, leases, and live-progress dependencies. |
| `driver.go` | Run state machine: PREPARE, READY, START, STOP, abort, finalization, and verdict. |
| `failures_test.go` | Failure, timeout, stale-fence, and recovery tests. |
| `fakes_test.go` | Test doubles for transport and storage dependencies. |
| `fanout.go` | Sends repeated NATS commands and tracks member acknowledgements. |
| `harness_test.go` | Shared test harness for constructing controllers and runs. |
| `integration_test.go` | Cross-component control-plane integration tests. |
| `integration_unix_test.go` | Unix-specific control-plane integration coverage. |
| `lease.go` | Redis lease acquisition, renewal, release, and fencing behavior. |
| `registry.go` | Worker liveness registry and heartbeat subject tracking. |
| `validate.go` | Run request, worker membership, and limit validation. |

### `internal/engine/`

The core open-loop scheduler and HTTP request execution engine.

| File | Purpose |
|---|---|
| `doc.go` | Package overview describing open-loop, monotonic timing, and histogram rules. |
| `engine.go` | Dispatches requests, controls concurrency, drains work, and coordinates recorder intervals. |
| `engine_test.go` | Core engine lifecycle and execution tests. |
| `coordinated_omission_test.go` | Proves that server stalls remain visible instead of hiding as closed-loop omission. |
| `histogram.go` | Creates the standard HDR histogram range and merges/reads histogram values. |
| `http.go` | HTTP request execution, timeout, response, and error classification. |
| `recorder.go` | Thread-safe counters and histograms with concurrent interval rotation. |
| `recorder_test.go` | Recorder counter and histogram correctness tests. |
| `schedule.go` | Fixed-rate intended-time schedule and microsecond rate scaling. |
| `schedule_test.go` | Scheduler timing and rate-accuracy tests. |
| `stop_test.go` | Graceful stop, drain, and stop-before-start behavior tests. |

### `internal/aggregator/`

Kafka ingestion, snapshot validation/deduplication, per-second merging, live progress, and final run results.

| File | Purpose |
|---|---|
| `aggregator.go` | Periodic dirty-second merge loop and finalization orchestration. |
| `aggregator_test.go` | Aggregator lifecycle and merge/finalization behavior. |
| `coordinated_omission_test.go` | Aggregation behavior for stalls and incomplete dispatch windows. |
| `cpu.go` | CPU percentile calculation from snapshot CPU readings. |
| `cpu_test.go` | CPU merge and percentile unit tests. |
| `fake_test.go` | Test doubles implementing aggregator storage and progress interfaces. |
| `helpers_test.go` | Shared test histogram, snapshot, and result builders. |
| `ingest.go` | Validates incoming Kafka records and writes them into PostgreSQL idempotently. |
| `ingest_test.go` | Snapshot ingest and protocol-validation tests. |
| `integration_test.go` | End-to-end PostgreSQL/Kafka aggregator integration tests. |
| `kafka.go` | Kafka consumer setup, rebalance handling, offset marks, and consumption loop. |
| `kafka_test.go` | Kafka client and rebalance behavior tests. |
| `merge.go` | Merges histograms, counters, intervals, and CPU fields across workers. |
| `merge_test.go` | Histogram merge correctness tests. |
| `progress.go` | Redis/PostgreSQL live progress publication and stale-write protection. |

### `internal/calibrate/`

Host calibration: jitter baseline, sustained-rate ramp, and profile output.

| File | Purpose |
|---|---|
| `profile.go` | Calibration profile format, validation, host matching, JSON loading/writing. |
| `ramp.go` | Ramp configuration and rate-step generation. |
| `run.go` | Runs jitter baseline and capacity ramp against an external or in-process target. |
| `calibrate_test.go` | Profile, ramp, and calibration behavior tests. |

### `internal/health/`

Verdict thresholds and signal evaluation.

| File | Purpose |
|---|---|
| `doc.go` | Package overview for verdict signals and unmeasured values. |
| `evaluate.go` | Combines health signals and applies `VALID` / `DEGRADED` / `INVALID` rules. |
| `evaluate_test.go` | Verdict combinations and unmeasured-signal tests. |
| `thresholds.go` | Default threshold values and custom threshold parsing/validation. |
| `verdict.go` | Verdict constants and result rank comparison. |

### `internal/procstat/`

Cross-platform process CPU-time measurement.

| File | Purpose |
|---|---|
| `doc.go` | Package overview for process CPU-time readings. |
| `procstat.go` | Common CPU source interface and reading helpers. |
| `cpu_unix.go` | Unix `getrusage` implementation. |
| `cpu_other.go` | Non-Unix implementation that reports CPU measurement unavailable. |
| `procstat_test.go` | CPU-source parsing and percentage tests. |

### `internal/runstate/`

The persisted finite state machine.

| File | Purpose |
|---|---|
| `doc.go` | Package overview and state-transition rules. |
| `runstate.go` | Run state constants and legal transition validation. |
| `runstate_test.go` | State-machine edge and legal-transition tests. |

### `internal/safety/`

Process safety limits and dead-man behavior.

| File | Purpose |
|---|---|
| `deadman.go` | Dead-man timer that stops load after lost controller heartbeats. |
| `doc.go` | Package overview for safety barriers and rate limits. |
| `ratecap.go` | Per-worker and per-run request-rate validation. |
| `safety_test.go` | Dead-man and rate-cap behavior tests. |

### `internal/store/`

PostgreSQL storage, migrations, Redis leases, run data, snapshots, calibration profiles, and monotonic fencing.

| File | Purpose |
|---|---|
| `aggregate.go` | Per-second and final histogram-result storage operations. |
| `aggregate_integration_test.go` | PostgreSQL histogram aggregation integration tests. |
| `calibration.go` | Calibration-profile insert and lookup operations. |
| `calibration_integration_test.go` | Calibration-profile database integration tests. |
| `clock_integration_test.go` | Worker clock-offset database integration tests. |
| `controlplane_integration_test.go` | Store/control-plane integration tests. |
| `cpu_integration_test.go` | Snapshot/result CPU database integration tests. |
| `doc.go` | Package overview for PostgreSQL as the durable system of record. |
| `integration_test.go` | General PostgreSQL integration tests. |
| `lease.go` | Redis-backed lease implementation and Lua compare-and-set scripts. |
| `migrate.go` | Embedded migration discovery, advisory locks, checksums, and schema migration. |
| `migrate_test.go` | Migration ordering, checksums, and safety tests. |
| `runs.go` | Run creation, transitions, events, worker records, stop requests, and views. |
| `runs_test.go` | Run state and record unit tests. |
| `snapshots.go` | Snapshot insert/deduplication, stream status, rejects, and merge reads. |
| `store.go` | PostgreSQL connection pool and fenced transaction primitives. |

#### `internal/store/migrations/`

| File | Purpose |
|---|---|
| `0001_init.sql` | Initial runs, run events/workers, snapshots, results, fence sequence, and schema migration tables. |
| `0002_stop_requested.sql` | Adds the unfenced stop-request timestamp used by all controllers. |
| `0003_calibration_profiles.sql` | Adds append-only calibration profile records. |
| `0004_worker_cpu.sql` | Adds CPU readings to snapshot and result records. |
| `0005_clock_offset.sql` | Adds worker clock offsets and uncertainty bounds. |

### `internal/stubserver/`

| File | Purpose |
|---|---|
| `stubserver.go` | HTTP target with configurable latency and a `/_stall?d=...` endpoint for coordinated-omission tests. |
| `stubserver_test.go` | Stub latency and stall behavior tests. |

### `internal/timingtest/`

Test-only host-stall detection and serialization for timing-sensitive tests.

| File | Purpose |
|---|---|
| `lock_flock.go` | Unix file-lock implementation that serializes timing tests. |
| `lock_other.go` | Non-Unix no-op/portable lock implementation. |
| `monitor.go` | Periodic scheduler-gap monitor used when timing tests run. |
| `monitor_test.go` | Monitor behavior tests. |
| `timingtest.go` | Public test-lock and host-monitor helpers. |
| `timingtest_test.go` | Timing helper tests. |

### `internal/transport/`

NATS command protocol and Kafka snapshot wire format.

| File | Purpose |
|---|---|
| `cmd.go` | Command subjects, IDs, envelope types, PREPARE/START/RATE/STOP payloads, and validation. |
| `cmd_test.go` | Command encoding/validation and protocol edge tests. |
| `doc.go` | Package overview for control and snapshot protocols. |
| `snapshot.go` | Version 3 hand-encoded snapshot protobuf, HDR base64 fields, counters, and validation. |
| `snapshot_test.go` | Snapshot range, counter, encoding, and protocol-version tests. |

### `internal/worker/`

Worker command handling, open-loop engine lifecycle, snapshot emission, heartbeats, and Kafka publishing.

| File | Purpose |
|---|---|
| `worker.go` | Main worker state machine, command NATS subscriptions, cached acknowledgements, and shutdown. |
| `worker_test.go` | Worker command and state behavior tests. |
| `capacity_test.go` | Capacity/profile and rate-cap rejection tests. |
| `clock_test.go` | Worker clock probe and wall-clock offset tests. |
| `connalive_other.go` | Non-Unix connection-liveness implementation. |
| `connalive_unix.go` | Unix connection-liveness implementation. |
| `coordinated_omission_test.go` | Worker-level proof of coordinated-omission preservation. |
| `cpu_test.go` | Worker process-CPU snapshot tests. |
| `emitter.go` | Per-second interval rotation, CPU readings, Kafka buffering, and final-snapshot publication. |
| `emitter_test.go` | Snapshot emission, sequencing, buffering, and delivery tests. |
| `integration_test.go` | End-to-end worker/NATS/Kafka/PostgreSQL tests. |
| `kafka.go` | Franz Kafka publisher implementation and delivery acknowledgement. |
| `kafka_test.go` | Kafka publisher behavior tests. |
| `warmup.go` | HTTP transport warm-up pool used during PREPARE. |
| `warmup_test.go` | Warm-up behavior and timeout tests. |

### `internal/natsconn/`

| File | Purpose |
|---|---|
| `natsconn.go` | Shared NATS connection for the controller and workers: TLS, NKey authentication, reconnects, and the startup permission check. |
| `natsconn_test.go` | TLS refusal, no-downgrade, and shipped-permission tests. |

### `internal/natstest/`

| File | Purpose |
|---|---|
| `natstest.go` | Runs an in-process NATS server from `deploy/nats/nats.conf` for tests. |

### `internal/kafkatest/`

| File | Purpose |
|---|---|
| `kafkatest.go` | Kafka test helpers and in-process test broker utilities. |

### `deploy/`

#### `deploy/compose/docker-compose.yml`

Starts the local infrastructure:

| Service | Role |
|---|---|
| `postgres` | PostgreSQL 16.4 system of record on port `5432`. |
| `redis` | Ephemeral Redis 7.4 leases/progress on port `6379`; persistence is disabled. |
| `nats` | NATS 2.14 command, heartbeat, and clock transport on ports `4222` and `8222`. |
| `kafka` | Apache Kafka 3.8 broker on port `9092` with internal listener `19092`. |

#### `deploy/nats/` and `docker-compose.nats-tls.yml`

NATS with TLS, NKeys, and per-worker permissions. Use it whenever NATS traffic leaves one trusted host: PREPARE carries request headers, including credentials. To try it locally:

```bash
deploy/nats/gen-dev-keys.sh   # throwaway keys in .cache/nats
docker compose --env-file .cache/nats/nats.env \
  -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.nats-tls.yml up -d --wait

go run ./cmd/worker -id w1 -max-rate 5000 \
  -nats-ca .cache/nats/ca.crt -nats-nkey .cache/nats/w1.nk
```

The control plane takes the same two flags with `controller.nk`. Add one entry per worker to `deploy/nats/nats.conf`.

#### `deploy/ci/host-stats.sh`

Captures CPU/memory/I/O pressure, free memory, swap counters, and timing context before and after Jenkins test stages. It helps distinguish a real code failure from a starved or memory-pressure host.

---

## HTTP API

| Method | Endpoint | Behavior |
|---|---|---|
| `POST` | `/runs` | Creates and starts a run; returns `202 Accepted`. |
| `POST` | `/runs/{id}/stop` | Requests stop. Stops before `START` become `ABORTED`. |
| `GET` | `/runs/{id}` | Returns state, config, workers, events, verdict, and results/diagnostics. |
| `GET` | `/runs/{id}/live` | Returns only provisional Redis/PostgreSQL progress, never a final verdict. |

Create-run fields:

| Field | Meaning |
|---|---|
| `id` | Optional run ID; autogenerated when omitted. |
| `workers` | Worker IDs that must acknowledge PREPARE. |
| `method` | HTTP method used by workers. |
| `target_url` | Target system URL. Stored as given: keep credentials out of the query string. |
| `headers` | Optional object of header name → value sent with every request. A `Host` header sets the Host line only. Values of sensitive headers (names containing `auth`, `token`, `secret`, `passw`, `key`, `session`, `cookie` or `signature`) reach the workers but are stored and shown as `[REDACTED]`. |
| `body` / `body_base64` | Optional request body sent with every request, as UTF-8 text or base64 (never both). At most 256 KiB; needs a `Content-Type` header. Stored as given. |
| `rate_per_worker` | Scheduled requests per second per worker. |
| `duration_ms` | Intended run duration. |
| `max_in_flight` | Maximum concurrent requests per worker. |
| `queue_depth` | Local queue depth before requests become `generator_dropped`. |
| `request_timeout_ms` | Per-request execution timeout. |
| `drain_timeout_ms` | Graceful drain window after dispatch stops. |
| `thresholds` | Optional health thresholds override. |

---

## Verdict model

Every run ends as `VALID`, `DEGRADED`, or `INVALID`. The worst signal determines the verdict:

| Signal | Valid behavior | What it detects |
|---|---|---|
| Dispatch lag | P99 within threshold | Generator scheduler delay |
| Achieved rate | Close to the target | Dispatcher loss or scheduling failure |
| Generator dropped | No or limited dropped requests | Concurrency/queue overflow |
| Snapshot completeness | All expected sequences received | Kafka/worker/aggregator data loss |
| Worker CPU | P95 within threshold | Generator saturation |
| Clock spread | Workers share a close wall-clock barrier | Distributed start skew |
| Worker lost | No lost worker | Worker liveness failure |
| Protocol violation | No protocol contradictions | Invalid/reused/contradictory messages |
| Abort | Not aborted | Controller/worker/lease failure |

An aborted run is always `INVALID`. An unmeasured signal is `DEGRADED`, never `VALID`. Invalid run numbers remain available as diagnostics rather than headline results.

Worker CPU and dispatch lag are judged per worker. A worker started with a calibration profile gets bounds derived from it, which can only be tighter than the defaults: for dispatch lag, `VALID ≤ min(1 ms, max(200 µs, 2 × the profile's normal lag))`. A per-run threshold override replaces every worker's bounds. Dispatch lag is also judged on the merged p99, and the worse of the two decides. See `docs/design.md` §5.

---

## Calibration

Run capacity calibration on an otherwise idle host:

```bash
go run ./cmd/calibrate run \
  -host-class c6i-2xl \
  -out profile.json \
  -target http://localhost:8080
```

Calibration:

1. Measures 20 seconds of idle dispatch jitter at 100 req/s.
2. Raises the request rate through a configured ramp.
3. Passes a step only when dispatch lag P99 is valid, no requests are dropped, and CPU stays within its threshold.
4. Records the last passing rate as the host capacity.

Load it in a worker:

```bash
go run ./cmd/worker -id w1 -max-rate 5000 -profile profile.json
```

The profile rejects mismatched CPU count, `GOMAXPROCS`, host profile method, or zero capacity. The worker reports the profile's CPU and dispatch-lag evidence in every PREPARE ack, and the verdict derives that worker's bounds from it.

---

## Tests and quality checks

Run unit tests:

```bash
go test -race ./...
```

Run integration tests after starting Compose:

```bash
go test -race -tags=integration ./...
```

Format, vet, and lint:

```bash
gofmt -l .
go vet ./...
go vet -tags=integration ./...
GOTOOLCHAIN=go1.27.5 go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...
```

Timing tests should run on an otherwise idle machine. A host scheduler stall, memory pressure, or swapping can invalidate a timing assertion. The repository includes host-stall monitoring and serializes timing-sensitive test stages in CI.

---

## Development invariants

1. Keep request dispatch open-loop.
2. Measure latency from intended send time, never actual send time.
3. Never subtract wall-clock timestamps to calculate durations.
4. Never skip or silently drop a request.
5. Merge HDR histograms; never average percentiles.
6. Keep PostgreSQL as the durable record and Redis ephemeral.
7. Fence every control-plane write that must be exclusive.
8. Deduplicate Kafka delivery by stream sequence.
9. Never weaken a safety or verdict threshold merely to make a test pass.
10. Add migrations for schema changes; never edit an already-applied migration.

For full protocol, storage, and implementation details, read [`docs/design.md`](docs/design.md).
