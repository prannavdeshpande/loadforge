# LoadForge design

Status: Phase 4 (control plane), every verdict signal measured (worker CPU, clock offset, dispatch window), mid-run RATE changes with snapshot version 5, worker CPU and dispatch-lag bounds from calibration profiles, configurable request headers and body with secrets redacted from storage, optional TLS and NKey permissions on NATS · Last updated: 2026-12-27

## 1. Goals and non-goals

**Goals**
- Latency numbers that stay correct when the system under test stalls, which means no coordinated omission.
- Many workers acting as one load generator: synchronised start, coordinated rate changes, merged results.
- Every result is labelled with whether the generator itself could be trusted during the run.

**Non-goals (Phase 0)**
- Running across several regions.
- Scripting in a language other than Go.
- Storing raw per-request traces.

## 2. Architecture

```
                         ┌───────────────────────────┐
     CLI / API ────────▶ │       controlplane        │ ── SQL ──────────▶ ┌────────────┐
                         │ run FSM · barrier · verdict│                    │  Postgres  │
                         └──────┬───────────┬────────┘ ◀─ lease+fence ─▶ │  (record)  │
                                │           │               ┌───────┐     └─────▲──────┘
                                │           └──────────────▶│ Redis │           │
          NATS req/reply:       │                           │leases │           │
          PREPARE/START/RATE/   │  heartbeat lf.run.<id>.hb └───────┘           │
          STOP (+ acks)         ▼                                               │
         ┌────────────┬────────────┬────────────┐                               │
         │  worker 1  │  worker 2  │  worker N  │ ═══ load ═══▶ system under test
         └─────┬──────┴─────┬──────┴─────┬──────┘                               │
               └──────── Kafka: loadforge.hdr.snapshots ───────┐                │
                         key = run_id:worker_id, 1 msg/s/worker │                │
                                                               ▼                │
                                                        ┌────────────┐          │
                                                        │ aggregator │──────────┘
                                                        └────────────┘
```

| Component | Owns | Talks to |
|---|---|---|
| controlplane | Run lifecycle, command issuing, verdicts | Postgres, Redis, NATS |
| worker | Open-loop scheduling, HDR recording, local safety | NATS, Kafka, system under test |
| aggregator | Merging snapshots, completeness tracking, result rows | Kafka, Postgres |
| calibrate | Per-host capacity and jitter baseline (§9) | Postgres (optional, `calibration_profiles`), a profile file the worker loads |

## 3. Storage: two kinds of state

### 3.1 Postgres is the system of record
Postgres holds everything that has to be durable or auditable:

| Table | Purpose |
|---|---|
| `runs` | Run config (the PREPARE payload with sensitive header values redacted, §6.1), current state, `fence_token`, verdict, `finalize_requested`, `stop_requested_at` (migration 0002, §8.5) |
| `run_events` | Append-only log of state transitions, commands (logged before they are sent, §3.3), acks, stop requests, rate changes (`rate_change`, `rate_skipped`, §8.1) and recoveries |
| `run_workers` | Workers joined to a run, their PREPARE ack data (capacity, and the calibration profile's identity and CPU evidence, migration 0008, and its dispatch-lag evidence, migration 0009, §5, §9) and their measured clock offset with its error bound (`clock_offset_err_ns`, migration 0005, §6.1) |
| `run_seconds` | Per-second merged histogram and counts from the aggregator |
| `run_snapshots` | Every ingested snapshot, keyed `(run_id, worker_id, seq)` so redelivery is stored once, with its CPU reading (migration 0004), dispatch window (migration 0006) and expected releases and schedule rate (migration 0007, §4.4) |
| `snapshot_rejects` | Kafka messages that failed to decode or validate, keyed by `(topic, partition, offset)` |
| `run_results` | Final merged histogram, percentiles and health summary, including worker CPU p95 (migration 0004) and each member's own CPU p95 (`cpu_p95_by_worker`, migration 0008), each member's own dispatch-lag p99 (`lag_p99_by_worker`, migration 0009), the summed dispatch window (migration 0006) and the summed expected releases (migration 0007, §4.5) |
| `run_rate_requests` | Requests to change a running run's per-worker rate (`POST /runs/{id}/rate`, migration 0007, §8.5): written without a fence, taken by the run's driver, which records either the RATE's `cmd_seq` or why it was skipped |
| `calibration_profiles` | Output of `cmd/calibrate` (migration 0003): one append-only row per calibration; the latest `measured_at` per host class wins (§9) |
| `schema_migrations` | Applied migrations with their SHA-256, maintained by `store.Migrate` |

- **Migrations** live in `internal/store/migrations/NNNN_name.sql`, numbered without gaps, and are embedded in every binary. `store.Migrate` applies the pending ones under a Postgres advisory lock, each in its own transaction. It refuses to start if an applied migration's checksum no longer matches its file (`ErrMigrationEdited`) or if the database has a version the binary doesn't know (`ErrSchemaTooNew`). `TestShippedMigrationsAreUnchanged` pins every shipped checksum, so an edit fails in CI before it reaches a database.
- **The schema enforces the verdict rule:** a run has a verdict exactly when it is `COMPLETED` or `ABORTED`, and an `ABORTED` run is always `INVALID`.
- **`run_events` is append-only**; a trigger rejects `UPDATE` and `DELETE`.
- **Unmeasured is `NULL`:** `run_workers.clock_offset_ns` (with `clock_offset_err_ns`; the schema requires both or neither) and `capacity_rps` stay `NULL` when nothing was measured, and the verdict engine treats `NULL` as not VALID. The `run_workers.calibration_*` columns are all `NULL` (or all set, with `calibration_strain_pct` optional) for a worker that loaded no profile: that worker is judged on the default CPU and dispatch-lag bounds, which is not an unmeasured signal. The lag evidence columns (`calibration_jitter_*_us`, `calibration_pass_lag_p99_us`, migration 0009) are all set or all `NULL`, and set only with a profile identity; `NULL` with a profile means the worker predates lag evidence, and it gets the default lag bounds.

Run state machine, stored in `runs.state` with every transition written to `run_events`:

```
PENDING → PREPARING → READY → RUNNING → STOPPING → COMPLETED
    └──────────┴─────────┴────────┴──────────┴────▶ ABORTED
```

The legal transitions are defined once, in `internal/runstate`. `store.Transition` checks them inside the fenced transaction that writes the new state and its `run_events` row, and it also requires the run to still be in the `from` state the caller expected (`ErrStateConflict` otherwise). There is no other edge: stopping a run before START means ABORTED.

### 3.2 Redis holds ephemeral coordination only
- **Leases:** `lf:lease:run:{run_id}` is set with `SET NX PX 10000`, and its value is the fencing token. The holder renews every 3s (`safety.LeaseRenewInterval`), so it survives two failed renewals. Renew and release are Lua compare-and-set scripts: only the holder of the current token can extend or delete the lease. A failed renewal means the lease is lost, and the holder stops at once.
- **Caches:** worker registry and recent run summaries. All of it can be rebuilt from Postgres.
- **Live progress:** `lf:progress:run:{run_id}` is a hash the aggregator rewrites after each merge, with `PX 30000`. It holds the run's summed counts so far and the percentiles of the **latest merged second only** (percentiles are never summed or averaged). Every write sets `provisional=true` and `verdict=PENDING`, so progress can never be mistaken for a result: the verdict is only ever read from Postgres. Several aggregators publish the same run, so the write is a Lua script that drops stale progress: a hash with `finalized=true` is never replaced by one without, and otherwise the hash with the higher `snapshots_merged` (the sum over the run's seconds, which only grows) wins. A failed write is logged and ignored.
- **Heartbeat gate.** A controller publishes a run's heartbeat only while `time.Since(send time of the last confirmed renewal) < G`, with `G = LeaseTTL − DeadManTimeout − 1s = 4s` (`controlplane.Config.HeartbeatGate`). The renewal's `PEXPIRE` lands after it was sent, so the lease cannot expire before that send time + 10s; the last heartbeat goes out before + 4s, and workers trip before + 9s. Workers therefore always stop before another controller can take the lease. One failed renewal leaves a 2s heartbeat gap (the next confirmation comes 6s after the last), well inside the dead-man timeout; two consecutive failures stop the run. `Config.Validate` enforces `G + DeadManTimeout < LeaseTTL` and `G > LeaseRenewInterval`.
- Persistence (AOF and RDB) is off. If Redis restarts, every lease is lost: each holder's next renewal is refused, it stops heartbeats and gives the run up, the workers' dead-man's switches stop the load, and the orphan sweep (§8.6) records the runs ABORTED / INVALID. Runs in flight are lost as measurements, but nothing durable is lost or corrupted.

### 3.3 Fencing tokens
1. Before taking a lease, the controller runs `SELECT nextval('fence_seq')`. Drawing the token from Postgres means it keeps increasing even if Redis loses everything.
2. The controller runs `SET lf:lease:run:{id} <token> NX PX 10000`.
3. Every guarded write includes the token:
   ```sql
   UPDATE runs SET state = $2, fence_token = $3
    WHERE id = $1 AND fence_token <= $3;
   ```
   If no rows are updated, the token is stale. The controller must drop the run immediately.

   In `internal/store` every guarded write runs in one transaction that first locks the run's row (`SELECT … FOR UPDATE`), fails with `ErrStaleFence` if the caller's token is lower than `runs.fence_token`, and otherwise raises `runs.fence_token` to the caller's token using the predicate above. Raising it means that once a new controller has written, every older token is rejected. The guarded writes are state transitions, events, PREPARE and STOP acks, marking a worker lost, and requesting finalization.
   - A worker's `final_seq` is recorded once. A STOP ack with a different value doesn't overwrite it: it is logged as a `protocol_violation` event, which feeds the verdict, and the write returns `ErrProtocolViolation`.
4. **`cmd_seq` survives a change of controller.** Before sending a command the controller appends a fenced `command` event carrying its `cmd_seq` (re-sends of the same command reuse it and log nothing). A controller that takes over a run continues at `MaxCmdSeq + 1`, so a worker never mistakes its STOP for a repeat of an older command, or ignores it as a lower seq.
5. A controller recovering an orphaned run first appends a `recovered` event with its new token. That raises `runs.fence_token`, so the old holder, if it was only paused, can write nothing more.
6. Every NATS command carries the token too. Workers remember the highest token they have seen for each run and reject anything lower, so a controller that paused and came back cannot issue commands.

## 4. Open-loop timing model

### 4.1 The problem: coordinated omission
A closed-loop generator waits for a response before sending the next request. When the server stalls, the generator sends less, and the requests that would have run into the stall never get recorded. The reported p99 then looks far better than what users actually experience.

### 4.2 The model
- When a run starts at `t_0` with rate `r`, request `i` has intended send time `t_i = t_0 + i/r`.
- **A `RATE` change makes the schedule a list of segments.** Segment 0 starts at `t_0` at the configured rate; a change to rate `r'` effective at `t_c` adds a segment whose request `j` is intended at `t_c + j/r'`. Segment `k` ends where segment `k+1` starts: its requests intended before `t_c` keep their times, and its slots at or after `t_c` are never released. Each time is computed directly from `j` with exact integer arithmetic, so nothing drifts.
  - `t_c` is always in the future when the change is accepted, inside `(t_0, t_0 + duration)` and after any earlier change (`engine.SetRate`; the worker NACKs anything else, §6.1). So no request that was already released or due is moved or skipped, and every intended time is still fixed before it arrives: the open-loop rule holds across the change.
  - A dispatcher sleeping towards a slot of the old segment is woken when a segment is added, so a change that starts sooner than its next slot is not released late.
  - Each segment starts with a request exactly at `t_c`, so a change can add at most one release per worker compared with the integral of the rate (§5).
- The dispatcher releases request `i` at `t_i` and does not wait on earlier requests.
- **Recorded latency = completion time − `t_i`.** If the server stalls for 2s, requests queued behind the stall record up to about 2s of latency, which is correct.
- **Dispatch lag** (`actual_send − t_i`) goes into its own HDR histogram. It measures the generator's own health, not the server's.
- **In-flight cap:** every worker has a maximum concurrency. Once it's reached, new requests queue locally and their latency is still measured from `t_i`. If the local queue overflows, the request is counted as `generator_dropped` and that count feeds the verdict. It is never silently removed.
- All timing uses the monotonic clock. Wall-clock time is used only for the `START` barrier, the clock probes that measure it (§6.1), and the snapshot interval labels.
- **The barrier is only as aligned as the workers' clocks.** Each worker turns `start_at` into its `t_0` on its own wall clock, so a worker whose clock runs 3ms ahead starts 3ms early. The spread of worker clock offsets is therefore how far apart the workers start, and it is a verdict signal (§5).

### 4.3 Per-second snapshots
- Every second a worker swaps its active histogram for a fresh one (double buffering, no lock on the hot path) and publishes a snapshot.
- Topic: `loadforge.hdr.snapshots`. Key: `{run_id}:{worker_id}`, so each worker's snapshots go in order to one partition.
- Payload (protobuf, hand-encoded in `internal/transport/snapshot.go`, which holds the field numbers): `version, run_id, worker_id, seq, interval_start, interval_end, latency_hist, lag_hist, send_delay_hist, ok, err, timeout, generator_dropped, intended, unfinished, clamped, final, reason, interval_ns, cpu_ns, cpu_window_ns, gomaxprocs, dispatch_ns, expected_mreq, target_mrate`.
  - The current version is **5**. Version 2 added `interval_ns` (field 19); version 3 added `cpu_ns`, `cpu_window_ns` and `gomaxprocs` (fields 20–22); version 4 added `dispatch_ns` (field 23); version 5 added `expected_mreq` and `target_mrate` (fields 24–25). All are required, and a decoder rejects any other version, so aggregators, workers and controllers are upgraded together with no run in flight: a version 4 snapshot reaching a version 5 aggregator is rejected, which counts as a protocol violation for its run.
  - `cpu_ns` is the worker process's CPU time (user + system, `getrusage(RUSAGE_SELF)`, via `internal/procstat`) over `cpu_window_ns` on its monotonic clock; `gomaxprocs` is its `GOMAXPROCS`. CPU percent is `cpu_ns ÷ (cpu_window_ns × gomaxprocs) × 100`, the quantity calibration bounds (§9). It covers the whole process: engine, Kafka and NATS clients, GC.
  - Readings are taken only on the emitter's rotation goroutine, never on the dispatch path: a baseline at `t_0` (not when the START barrier is armed), one after each rotation and one for the final snapshot. Consecutive windows meet end to start, so no CPU time falls between snapshots. Each is one syscall per second and no heap allocation.
  - `cpu_window_ns = 0` means no reading (then `cpu_ns = 0`): a run stopped before START, a platform without `getrusage`, or a failed call. A failed reading also leaves the next snapshot without one, since it has no baseline. A worker never sends an estimate in place of a reading.
  - `interval_ns` is the interval's length on the worker's monotonic clock. The worker takes it from the engine's interval before writing the wall-clock labels, which carry no monotonic reading. An interval from a run that never started has length 0.
  - Histograms are HDR V2 compressed (base64, the HDR interchange format) and must cover 1µs–60s at 3 significant digits; a decoder rejects any other range.
  - `intended` is the number of requests released in the interval. The verdict needs it for "dropped ÷ intended" and "achieved ÷ target rate".
  - `dispatch_ns` is the part of the interval, on the worker's monotonic clock, during which its dispatcher was keeping to its schedule (`engine.Interval.DispatchWindow`). The run's **dispatch window** is `[t_0, dispatch_end)`, where `dispatch_end` is the end of the schedule (`t_0 + duration`, or the moment of STOP if that came first), or the moment of the last overdue release if the dispatcher was still behind then. Each snapshot carries its interval's overlap with that window, so:
    - time before `t_0` and the drain after `dispatch_end` count for nothing: an interval spent only draining, a final snapshot after the drain, and a run stopped before START all have `dispatch_ns = 0`;
    - a dispatcher that keeps up has a window equal to the scheduled span, while one that is `L` behind at the end has a window `L` longer for the same number of releases, which is exactly its shortfall;
    - a target that stalls does not move it: the dispatcher still releases on schedule, so the stall shows in latency (and `generator_dropped` if the queue overflows), not in the rate. Requests waiting behind the in-flight cap were still released.
    - The window can end before `t_0 + duration` only when the run itself does: the last request completes before the schedule's end, so the final interval is closed early. The window then stops with the run, which can only round the ratio up by at most one request.
  - `expected_mreq` is how many releases the worker's schedule called for during `dispatch_ns`, in thousandths of a request: the integral of the schedule's rate (§4.2) over the interval's part of the dispatch window. While a dispatcher that is behind at the end of its schedule keeps releasing overdue requests, the last segment's rate continues, so a run with no rate change has `expected_mreq = rate × dispatch_ns` exactly, as version 4's denominator did. The engine takes the integral cumulatively from `t_0` and each interval reports the difference, so a run's snapshots sum exactly to the integral over its whole window, with no rounding drift. It is 0 whenever `dispatch_ns` is (enforced by encoders, decoders and the schema).
  - `target_mrate` is the rate of the last segment the worker's schedule held when the interval closed, in milli-requests per second: the most recent rate it accepted, including one that takes effect later. It is always positive. The final snapshot's value is checked against the run's commanded rate (§5).
  - `dispatch_ns` is computed at rotation from the same readings as `interval_ns`, so `0 ≤ dispatch_ns ≤ interval_ns`; encoders, decoders and the schema all enforce that. "`dispatch_ns = 0` ⇒ `intended = 0`" also holds in practice but is not enforced: a nanosecond tie at a rotation could break it, and a rejected snapshot would make the run INVALID.
  - `interval_start` and `interval_end` are wall-clock unix nanoseconds, used as labels only. A worker computes each label as `wall(t_0) + (monotonic time since t_0)`, so a wall-clock step during a run cannot make labels go backwards or overlap.
  - `reason` is set on the final snapshot only: `completed`, `stop`, `deadman` or `shutdown`.
  - Per interval, `latency_hist` and `send_delay_hist` each hold `ok + err + timeout` values and `lag_hist` holds `intended` values. Encoders and decoders reject a snapshot that breaks this.
- Rotation runs on the grid `t_0 + k·1s`. The interval still open when the run ends is published as the final snapshot, so the snapshots of a run sum exactly to its totals.
- A snapshot that cannot be published still uses up its `seq`, so the aggregator sees the gap. A `seq` is never reused.
  - Rotation never waits on Kafka: a worker buffers up to 60 snapshots, and drops (and counts) any beyond that.
  - The final snapshot waits for buffer room instead, and the STOP ack is sent only after Kafka has acked it. If it could not be delivered, the ack's `detail` says so.
- A worker that acked PREPARE always publishes exactly one final snapshot, even if the run is stopped before START (an empty interval).
- The aggregator expects `seq` values to be contiguous for each `(run_id, worker_id)`. A gap is counted as missing seconds.
- The aggregator merges histograms per second across workers and writes them to `run_seconds`. At the end it merges everything into `run_results`.

### 4.4 Idempotent ingestion
Kafka delivers at least once. The aggregator writes are safe without a lease because each one is idempotent or monotonic:
- `run_snapshots` inserts use `ON CONFLICT (run_id, worker_id, seq) DO NOTHING`, and offsets are committed only after the insert commits, so a crash means redelivery and never double-counting.
- `snapshot_rejects` is deduplicated on `(topic, partition, offset)`. The table has no foreign key to `runs`, so a stray message can't block a partition.
- A `run_seconds` row is replaced only by a merge of **at least as many** snapshots (`snapshots_merged`). Snapshots never change and only accumulate, so the merge with more inputs is the newer one, and a slow aggregator can't overwrite a fresher merge.
- `run_results` is written once (`ON CONFLICT DO NOTHING`).
- `run_snapshots.interval_ns` is the interval's length on the worker's monotonic clock, carried by snapshot field `interval_ns` (§4.3). Summed into `run_seconds.interval_ns_total` and `run_results.interval_ns_total`, it gives worker-seconds of recording without subtracting wall-clock labels. It is **not** the dispatch window: the final interval runs until the drain ends, and the emitter keeps rotating during a long drain, so it includes time in which nothing was intended. That is what `dispatch_ns` is for (below).
- `run_snapshots.dispatch_ns` (migration 0006) stores the snapshot's dispatch window (§4.3). The schema checks `0 ≤ dispatch_ns ≤ interval_ns`. It is NULL only on rows stored before version 4, which read as unmeasured, never as 0. A redelivery must match it too; a different window under a stored seq is a reused seq and is rejected.
- `run_snapshots.expected_mreq` and `target_mrate` (migration 0007) store the snapshot's expected releases and schedule rate (§4.3). The schema checks `expected_mreq ≥ 0`, `target_mrate > 0` and that `expected_mreq` is 0 without a dispatch window. They are NULL only on rows stored before version 5, which read as unmeasured. A redelivery must match them too; a difference under a stored seq is a reused seq and is rejected.
- `run_snapshots.cpu_ns`, `cpu_window_ns` and `gomaxprocs` (migration 0004) store the snapshot's CPU reading. They are NULL only on rows stored before version 3, which read as no reading. A redelivery must match them too; a different reading under a stored seq is a reused seq and is rejected.

### 4.5 The aggregator (`internal/aggregator`, `cmd/aggregator`)
**Ingest.** One Kafka consumer group (`loadforge-aggregator`) reads `loadforge.hdr.snapshots`. Offsets are committed only for records marked after their Postgres write committed (`AutoCommitMarks`, with marks committed on revoke and on shutdown), and a rebalance waits until the current poll is handled. A Postgres failure is retried with backoff and never skipped, so the partition waits instead of losing a snapshot. For each record:
1. Decode the payload (v5, standard histogram ranges, the counter invariants, the CPU fields, `dispatch_ns` within `interval_ns`, `expected_mreq` 0 without a window, `target_mrate` positive).
2. Check the key equals `{run_id}:{worker_id}` from the payload.
3. Check the worker is a member of the run (`run_workers`).
4. Check the record against the worker's stream: no seq after its final seq (from the STOP ack, else from a stored final snapshot); a final snapshot exactly at the final seq and nowhere else; no final snapshot below a stored seq.
5. Insert into `run_snapshots`. If the key already exists, compare content: a redelivery is a no-op, a different snapshot under a reused seq is rejected.

A record failing steps 1–5 goes to `snapshot_rejects`, attributed to the run when the key or payload names one. Every reject attributed to a run counts as a protocol violation for it (§5).

**Merging.** Each second the aggregator merges every second of every unfinalized run that has more stored snapshots than its `run_seconds` row was merged from. It merges from Postgres, holding no state of its own, so a restart or several aggregators at once is safe. Workers share the START barrier and the rotation grid, so `seq k` is the same second on every worker.

**Finalization.** A run in `STOPPING`, `COMPLETED` or `ABORTED` with no result is finalized when every member's stream `0..final_seq` is stored, or straight away once the controller has set `finalize_requested`. The finalizer re-merges every second, then merges every snapshot inside each worker's stream into `run_results` (written once).
- Expected snapshots per worker are `final_seq + 1` when the final seq is known.
- A worker whose stream never ended (lost, or finalization forced) is expected to have reached the highest seq any member reached. That is a lower bound, so completeness is never overstated.
- `rejected_snapshots` counts the run's rejects.
- **Worker CPU p95** (`run_results.cpu_p95_pct`, from `cpu_samples` snapshots): for each member, the nearest-rank p95 (always one of the samples, never interpolated) of CPU percent over the snapshots in its stream that released requests (`intended > 0`); the run's figure is the highest across members, and each releasing member's own p95 is kept in `run_results.cpu_p95_by_worker` (migration 0008) so the verdict can judge it against that worker's bounds (§5). Drain-only snapshots are left out, since their low CPU would flatter the generator. It is NULL, so unmeasured (§5), if any member released requests in a snapshot without a CPU reading, if none of a member's stream is stored, or if no member released anything: the maximum over only the workers that reported could understate it.
- **Dispatch-lag p99** (`run_results.lag_p99_us`) is read from the lag histogram merged over every snapshot of every member. **Each member's own** (`run_results.lag_p99_by_worker`, migration 0009) is read from that worker's lag histograms merged over its stream, for the members that released requests, so the verdict can judge it against that worker's bounds (§5). Both are percentiles of merged histograms, never averaged. The merged p99 is **not** bounded by the per-worker values: the histogram rounds each quantile's rank to the nearest count, so two workers of 160 releases are each read at rank 158 and the merged 320 at rank 317, which can be above both. The store checks only the shape (set exactly when requests were released, worker IDs, 0 to 60s).

**Dispatch window** (`run_results.dispatch_ns_total`): the sum of `dispatch_ns` over every snapshot inside each member's stream, the same snapshots whose `intended` is summed. Windows are summed, never turned into per-snapshot ratios and averaged, so a slow second followed by a catch-up second counts as what it was, and drain-only snapshots add nothing to either side. A lost snapshot takes its releases and its window with it (completeness reports the gap). It is NULL if any merged snapshot has no `dispatch_ns`. Since version 5 it appears in the achieved-rate signal's detail only.

**Expected releases** (`run_results.expected_mreq_total`): the sum of `expected_mreq` over the same snapshots, the denominator of achieved ÷ target rate. Each worker's value follows its own stepped schedule, so a run whose rate changed is judged against what each schedule actually called for. Like the window, counts are summed across snapshots and workers and divided once, never averaged as per-snapshot or per-worker ratios, and drain-only snapshots add nothing. It is NULL, so unmeasured (§5), if any merged snapshot has no `expected_mreq`.

**Who writes the verdict.** The aggregator holds no lease, so it never writes `runs`. The controller builds the inputs with `store.VerdictInputs`, calls `health.Evaluate` and moves the run to its terminal state with the verdict and `verdict_detail` in one fenced `Transition`. Before then `run_results` is internal and is never displayed.

## 5. Verdict engine

Each run gets one verdict, which is the **worst** of its health signals. Thresholds are defaults, can be set per run (`runs.thresholds`, a JSON object of `health.Thresholds` keys; `{}` means the defaults), and are stored alongside the verdict. An unknown key or a malformed band (a VALID bound looser than its DEGRADED bound, a ratio outside [0, 1]) is an error, not a silent default. The VALID bounds for drops (0) and completeness (100%) are fixed and cannot be overridden.

| Signal | VALID | DEGRADED | INVALID |
|---|---|---|---|
| Dispatch lag p99, merged and per worker (bounds below) | ≤ 1 ms | ≤ 10 ms | > 10 ms |
| Achieved ÷ target rate | ≥ 99% | ≥ 95% | < 95% |
| `generator_dropped` ÷ intended | 0 | ≤ 0.1% | > 0.1% |
| Snapshot completeness | 100% | ≥ 99% | < 99% |
| Worker CPU p95, per worker (bounds below) | ≤ 70% | ≤ 85% | > 85% |
| Clock offset spread across workers | ≤ 1 ms | ≤ 5 ms | > 5 ms |
| Worker lost mid-run | none | n/a | any |
| Fencing or protocol violation | none | n/a | any |

How each signal is measured (`internal/health`):

| Signal | Measured as | Unmeasured when |
|---|---|---|
| Dispatch lag p99 | the worst of the p99 of the run's merged lag histogram (`run_results.lag_p99_us`) against the run's bounds and each member's own p99 (`run_results.lag_p99_by_worker`, §4.5) against its own bounds (below); the value is the p99 that decided it | nothing was released; or requests were released but no member's own p99 is recorded; or the result has no per-worker values (written before migration 0009) and a member has calibrated bounds |
| Achieved ÷ target rate | Σintended ÷ (`run_results.expected_mreq_total` / 1000), both summed over every snapshot of every worker (§4.3, §4.5). The expected count is each worker's schedule integrated over its dispatch window, so it follows mid-run RATE changes (§4.2) | no result; a merged snapshot predates version 5; or nothing was scheduled (the summed expected count is 0) |
| `generator_dropped` ÷ intended | from `run_results` | nothing was released |
| Snapshot completeness | received ÷ expected snapshots (§4.5) | nothing was expected |
| Worker CPU p95 | each member's nearest-rank p95 of per-snapshot CPU percent (`run_results.cpu_p95_by_worker`, §4.3, §4.5), judged against its own bounds (below); the signal is the worst, its value the p95 of the worker that decided it | no result; or a worker that released requests has a snapshot without a CPU reading or no stored snapshots; or nothing was released; or the per-worker values disagree with `cpu_p95_pct` |
| Clock offset spread | max − min of `run_workers.clock_offset_ns`, banded with each worker's `clock_offset_err_ns` (below) | any member's offset is `NULL`: it answered no clock probe, or its START ack carried no `clock_step_ns`. A one-worker run has no spread: 0, VALID |
| Worker lost mid-run | any `run_workers.lost` | never |
| Fencing or protocol violation | `protocol_violation` events, plus `snapshot_rejects` attributed to the run, plus each member whose stored final snapshot reports a `target_mrate` other than the run's commanded rate (the last `rate_change`, else the configured rate) | never |

- **Unmeasured is DEGRADED, never VALID**, and `verdict_detail.unmeasured` lists each one. Every signal is now measured on a healthy run, so a run whose generator kept to its schedule can be **VALID**: dispatch lag (merged and per worker) and drops from the result, the achieved rate from the expected releases (snapshot version 5), worker CPU (version 3) and clock offset spread (clock probes).
- **Achieved ÷ target rate** counts releases, including those later dropped (which have their own signal). The engine never skips a request, so what it detects is a dispatcher that could not keep up: one `L` behind when its schedule ends scores about `D ÷ (D + L)` for a run of length `D`. A dispatcher that fell behind mid-run and caught up scores ≈ 1 here; that is dispatch lag's job. Integer slot counts mean a generator that keeps up scores marginally above 1 on short or slow runs, never below; each rate change can add one more release per worker (§4.2).
- **The commanded rate is checked.** The expected count comes from each worker's own schedule, so it cannot show a worker that acked a RATE without applying it: its schedule, and so its expected count, would simply stay at the old rate. Every final snapshot's `target_mrate` must therefore equal the run's commanded rate, and a member whose does not is a protocol violation, so the run is INVALID. A worker records the last rate it accepted even when the run stops before that rate took effect, so a stop just after a RATE is not mistaken for a mismatch.
- **Clock spread is banded on what the measurements can show.** Each worker's true offset lies within `offset ± err`. The run is VALID on this signal only if the widest spread those intervals allow, `max(offset+err) − min(offset−err)`, is within the VALID bound; INVALID only if the narrowest, `max(offset−err) − min(offset+err)`, is beyond the DEGRADED bound; DEGRADED otherwise. A measurement too coarse to decide is never VALID and never INVALID. The reported value is the spread of the point estimates; `detail` gives both bounds.
- **Worker CPU bounds come from each worker's calibration** (§9), by precedence, decided once per run:
  1. **Per-run override.** If `runs.thresholds` sets `cpu_valid` or `cpu_degraded`, both CPU bounds come from the override (a key left out takes its default) for every worker, and profiles are ignored for CPU. An override's VALID bound is never paired with a profile's DEGRADED bound.
  2. **Calibration profile.** A worker whose PREPARE ack carried calibration evidence (§6.1) gets `DEGRADED ≤ min(85, strain_pct)` and `VALID ≤ min(70, DEGRADED)` when `strain_pct` is set, else 70 / 85, each rounded down to 0.1%. `strain_pct` is the CPU of the calibration step at which the scheduler fell behind (dispatch lag or drops). Calibration never loosens a bound: it measured nothing above the VALID CPU bound. The VALID bound is not the capacity step's CPU (`pass_pct`, recorded for audit): that is a 10s average, and a 1s p95 at the same rate can exceed it, so a healthy run at calibrated capacity would be marked DEGRADED. Below the strain point the run's own dispatch-lag and drop signals guard the measurement.
  3. **Defaults** (70 / 85) for a worker that loaded no profile. An uncalibrated worker is not an unmeasured signal, so a run without profiles can still be VALID.
  - Each worker's p95 is judged against its own bounds; workers that released nothing are not judged. `verdict_detail.cpu_bands` records every member's bounds, their source (`override`, `calibration` or `default`), its p95 and its strain point; `thresholds.cpu_*` apply only to workers whose source is `override` or `default`.
  - A result written before migration 0008 holds only the highest p95. It is judged against the strictest bounds of any member, which can only make the verdict worse, never better.
- **Dispatch-lag bounds come from each worker's calibration** (§9) by the same precedence, decided once per run and independently of CPU's:
  1. **Per-run override.** If `runs.thresholds` sets `lag_p99_valid_us` or `lag_p99_degraded_us`, both lag bounds come from the override (a key left out takes its default) for every worker, and profiles are ignored for lag.
  2. **Calibration profile.** A worker whose PREPARE ack carried lag evidence (§6.1) gets `VALID ≤ min(1000, max(200, 2 × max(jitter_p99, pass_p99)))` µs and the default `DEGRADED ≤ 10 ms`. `jitter_p99` is the profile's jitter baseline p99 (the idle scheduler at 100 req/s) and `pass_p99` the capacity step's dispatch-lag p99 (the highest rate the worker accepts). Calibration never loosens a bound: the ramp's own stop limit is the default VALID bound, so it measured nothing above it, and the DEGRADED bound stays the default because no step measures anything between the two. The capacity step is part of the evidence because a run at calibrated capacity naturally lags more than the idle baseline; the 2× headroom and the 200µs floor absorb histogram resolution and the difference between a 10s step and a whole run.
  3. **Defaults** (1 ms / 10 ms) for a worker that loaded no profile, or whose ack carried no lag evidence (a worker from before migration 0009).
  - **Every worker is judged, calibrated or not**, against its own bounds, so one slow worker is not averaged away by the merged p99. The merged p99 is still judged against the run's bounds (`thresholds.lag_*`: the override, else the defaults) and the signal is the worse of the two: the merged p99 can exceed every worker's (§4.5), so judging workers alone could pass a run the merged check fails. The run's verdict on this signal is therefore never better than the merged check alone would give, which is what was judged before migration 0009.
  - Workers that released nothing are not judged. `verdict_detail.lag_bands` records every member's bounds, their source (`override`, `calibration` or `default`), its p99 and its evidence.
  - A result written before migration 0009 holds only the merged p99. With no calibrated member (or under an override) the merged p99 is judged against the run's bounds, as before. With one, the signal is unmeasured: the merged p99 can be below the worker that broke its own bounds, so judging it against the strictest bounds could make the verdict better, never only worse.
- With no `run_results` row, every snapshot-derived signal is unmeasured.
- An `ABORTED` run is INVALID whatever its signals.
- **A stream that ended early aborts the run.** If any member's stored final snapshot has reason `deadman` or `shutdown`, that worker stopped generating load before the run's end (for example on a one-way partition that dropped controller heartbeats but not the worker's). The controller then records the run ABORTED / INVALID instead of COMPLETED (`FinalReasons`, §8.4).
- `verdict_detail` is the full `health.Result`: the verdict, every signal with its value and band, the thresholds used, and the lists of degraded, invalid and unmeasured signals.

- **VALID:** the generator kept to its schedule, so latency reflects the system under test.
- **DEGRADED:** results are usable but the generator was under strain; the report lists which signals degraded.
- **INVALID:** the generator itself distorted the measurement. Results are kept for debugging but are never shown as headline numbers.

## 6. NATS control protocol

### 6.1 Subjects
| Subject | Direction | Purpose |
|---|---|---|
| `lf.run.<run_id>.cmd` | controller → workers (request/reply) | PREPARE, START, RATE, STOP. Workers subscribe to `lf.run.*.cmd`. |
| `lf.run.<run_id>.hb` | controller → workers (publish, every 1s) | Controller heartbeat that keeps workers running |
| `lf.worker.<worker_id>.hb` | worker → controller (publish, every 1s) | Worker liveness: `{worker_id, run_id}`, with `run_id` empty when idle |
| `lf.worker.<worker_id>.clock` | controller → one worker (request/reply) | Clock probe `{run_id, probe_seq}`, reply `{worker_id, run_id, probe_seq, recv_at, hold_ns}`. Not a control command: it changes nothing on the worker and needs no fence |

Every command carries `{run_id, cmd_seq, fence_token, deadline}`. Every ack carries `{worker_id, run_id, cmd_seq, status, detail}`. Commands and acks are JSON (`internal/transport/cmd.go`).

- **The request:** PREPARE carries `method`, `target_url`, `headers` (an object of name → value) and `body` (base64 in JSON). Every worker sends exactly that on every request (`engine.NewHTTPDoer`). Rules, checked by `transport` on both sides (the controller refuses with 400, a worker NACKs):
  - At most 64 headers; a name is an RFC 9110 token of at most 256 bytes, and two names may not differ only in case; a value is at most 8 KiB with no control character other than tab; names and values together at most 32 KiB. The method must be a token too.
  - The client owns `Content-Length`, `Transfer-Encoding`, `Connection`, `Keep-Alive`, `Proxy-Connection`, `Upgrade`, `TE` and `Trailer`, so a run may not set them. `Expect` is refused as well: `100-continue` would make the client wait before sending the body, and the wait would be recorded as latency.
  - A `Host` header sets the request's Host line only. Dialing (the warm connections), the TLS server name and certificate checks follow `target_url`.
  - The body is at most 256 KiB, needs a `Content-Type` header, and is refused on `HEAD`. `Content-Length` comes from the body.
  - An error names the offending header, never its value.
  - The controller also refuses (400) a run whose PREPARE would not fit in one NATS message, measured against the server's `max_payload` with 1 KiB of headroom.
  - On a worker, each request clones the header map and reads the shared body bytes through its own reader, so executors share no mutable state and no body bytes are copied. A body and three headers add 8 allocations per request to a GET, independent of the body's size (pinned by `TestHTTPDoerAllocationsDoNotGrowWithBody`).
- **Secrets.** A header is sensitive when its lower-cased name contains `auth`, `token`, `secret`, `passw`, `key`, `session`, `cookie` or `signature` (`transport.IsSensitiveHeader`). The list is deliberately broad: redacting a header that was not secret only costs audit detail.
  - Workers get the full values in PREPARE. Everything stored or shown gets `Prepare.Redact()`: those values replaced by `[REDACTED]`, the body kept as it is, and `redacted: true`. That is `runs.config`, and so `GET /runs/{id}`. Commands, acks, events and logs never carry a header value.
  - A redacted config never validates as a PREPARE, and the driver refuses to send one, so a config read back from Postgres (orphan recovery, §8.6) can never reach a worker. Only the controller that created a run holds its full config, in memory, and only it sends PREPARE.
  - PREPARE itself carries the full values, so they are protected in transit only when NATS runs with TLS and permissions (§6.4). Without them, anyone who can reach NATS can read the secrets.
  - Not covered: the body and `target_url` are stored as given, so a secret in either is stored too; put credentials in headers.
- **Request digest.** The PREPARE `ready` ack carries `request_digest`, the SHA-256 of a length-prefixed encoding of the method, URL, headers (canonical names, sorted, sensitive values redacted) and body (`Prepare.RequestDigest`). The controller compares it with its own. A `ready` ack whose digest is missing or different is a protocol violation and aborts the run before START, so a worker that did not load exactly the run's request cannot join it. This matters because workers decode commands leniently: one that predates headers and bodies would ignore them and send a bare request, and the run could still look VALID. The digest is required on every run, a plain GET's included. The digest covers no secret value, so it can be stored in the ack's event.
- **Membership:** PREPARE lists every worker in the run (`workers`). A worker that isn't listed never replies to any of that run's commands, so the controller sees missing acks rather than replies from outsiders.
- **Run and worker IDs** are 1–64 characters of `[A-Za-z0-9_-]`, because they appear in NATS subjects and in the Kafka key.
- **Ack status:** `ready` (PREPARE), `armed` (START), `scheduled` (RATE), `stopped` (STOP, with `final_seq`) or `nack` (with `detail`).
- **PREPARE ack data:** `capacity_rps` and `calibration` (`{host_class, measured_at, pass_pct, strain_pct?, lag?}`, with `lag` = `{jitter_p50_us, jitter_p99_us, jitter_p999_us, jitter_max_us, pass_p99_us}`), both explicit `null` for an uncalibrated worker (§9). `calibration` identifies the profile the worker loaded and carries its CPU and dispatch-lag evidence, from which the verdict derives the worker's CPU and lag bounds (§5); `measured_at` is a label, never subtracted. `lag` is absent from a worker that predates it, which then gets the default lag bounds. A malformed `calibration` (bad host class, no `measured_at`, a negative or non-finite percentage, a lag outside 0 to 60s, or jitter percentiles out of order) is a protocol violation and aborts the run; it is never stored.
- **Repeats and stale tokens:** a repeated `(run_id, cmd_seq)` gets the cached ack again. A `cmd_seq` below the last one handled, or a `fence_token` below the highest seen, is ignored with no action and no reply. A reused `cmd_seq` carrying a different command type is a protocol violation: the worker logs it and ignores it.
- **One run at a time:** a worker NACKs a PREPARE (`busy with run …`) while another run is prepared, running or stopping.
- **START:** if `start_at` has already passed when the START arrives, the worker NACKs it.
- **PREPARE warm-up is DNS resolution and TCP connects only.** No HTTP request reaches the target before `t_0`.
  - A worker opens `min(max_in_flight, 64)` connections. The run's HTTP client uses them before dialing new ones.
  - Before a warm connection is used, a non-blocking peek checks that the target has not closed it while idle. A dead one is discarded, so the generator's own stale connection is never recorded as a target error.
  - If the name does not resolve or no connection opens, the PREPARE is NACKed with a `warm-up:` detail.
  - Warm-up runs only for a PREPARE the worker would accept, so a refused config never contacts the target.
  - Requests go directly to the target with no HTTP proxy, because the warm connections do.
- **RATE** `{rate, effective_at}` changes a running run's per-worker rate from `effective_at` (§4.2). The controller sends it only while the run is RUNNING, for a request made through `POST /runs/{id}/rate` (§8.1, §8.5).
  - A worker turns `effective_at` into a monotonic time once, on receipt, as it does `start_at`, and acks `scheduled`. It NACKs a RATE when it is not running (`not running`), when `effective_at` has passed, is not after `start_at`, is at or after the end of the run, or is not after its previous rate change, and when the rate exceeds its rate cap or calibrated capacity.
  - Every member must ack by `effective_at − RateAckMargin` (production: `effective_at = now + 2s`, margin 500ms). A NACK, a missed deadline or an ack with another status aborts the run, exactly as during START: some workers on the new rate and some on the old would be a mixed schedule.
  - Repeats and fencing are as for every command: a re-sent RATE gets the cached ack and changes nothing.
  - The workers' clocks place `effective_at` within the clock offset spread of each other, the same bound that applies to `start_at` (§4.2).
- **There is no ABORT command.** The controller aborts by sending STOP and recording ABORTED itself. A worker that receives SIGTERM stops gracefully, with `reason=shutdown`.
- **Clock offset is measured by the controller with clock probes**, NTP-style, after every PREPARE ack and before READY (`internal/controlplane/clock.go`):
  - It sends each member 8 probes, 20ms apart, each waiting up to 250ms. A worker answers only for a run it has prepared and not yet started, on its own subscription, so a probe never waits behind command handling. The reply carries the worker's wall clock at receipt (`recv_at`) and how long it held the probe on its monotonic clock (`hold_ns`).
  - With the probe sent at controller wall time `sent` and answered `elapsed` later on the controller's monotonic clock: `rtt = elapsed − hold`, `offset = recv_at − sent − rtt/2` (worker minus controller). However the round trip splits between the two directions, the true offset lies within `offset ± ⌈rtt/2⌉`. Only `sent` and `recv_at` are wall-clock readings, so a clock step during a probe cannot distort it.
  - The probe with the smallest `rtt` is kept, which bounds asymmetry best. A reply naming another worker, run or `probe_seq` (a late reply) is discarded.
  - **Clock steps before START.** The worker remembers the first probe it answered on both clocks; its `armed` ack carries `clock_step_ns`, how far its wall clock moved against its monotonic clock since then. The controller adds `|clock_step_ns|` to that worker's error bound, so a step between the probes and the barrier widens the bound instead of going unnoticed.
  - Once START is acked, the controller stores each member's `clock_offset_ns` and `clock_offset_err_ns` (`RecordClockOffset`, fenced) and a `clock_offset` event with the probes sent and answered, the chosen `rtt`, and the step. A worker that answered no probe, or whose START ack carried no step, is stored `NULL` (unmeasured) with the reason; the run is not aborted, because a failed measurement is not a failed command.
  - Controller and workers are upgraded together. A mixed pair still fails safe: a worker from before clock probes does not answer (unmeasured), and a controller from before them sends none (unmeasured). The PREPARE ack no longer has a `clock_offset_ns` field.
- **Capacity** in the PREPARE ack is the worker's calibrated capacity when it was started with `-profile` (§9), and `null` (unmeasured) otherwise. A calibrated worker NACKs a PREPARE whose per-worker rate exceeds it, exactly as it NACKs one above its rate cap.

### 6.2 Barrier sequence
```
controller                                   workers (all N)
    │── PREPARE(config, fence) ──────────────▶│ load config, warm connections
    │◀── ACK(ready, capacity) ────────────────│
    │   all N acks before deadline? else ABORT
    │── CLOCK PROBE × 8 (per worker) ────────▶│ reply recv_at, hold_ns
    │◀── reply ───────────────────────────────│
    │   state: READY
    │── START(start_at = now + 2s) ──────────▶│ arm the timer for start_at
    │◀── ACK(armed, clock_step_ns) ───────────│
    │   store clock offsets ± error bounds
    │   all N acks before start_at − 500ms? else STOP + ABORT
    │   state: RUNNING              at start_at: t_0 = start_at, dispatching begins
    │── RATE(rate, effective_at) ────────────▶│ new schedule segment from effective_at
    │◀── ACK(scheduled) ──────────────────────│
    │   all N acks before effective_at − 500ms? else STOP + ABORT
    │── STOP ────────────────────────────────▶│ stop dispatching, drain in-flight up to
    │                                         │ the timeout, publish final snapshot
    │◀── ACK(final_seq) ──────────────────────│
    │   aggregator waits until it has seq 0..final_seq for each worker
    │   state: COMPLETED → verdict
```
- Any NACK or missed deadline during PREPARE or START aborts the whole run. The run never starts with only some workers.
- **Deadlines** (production values, `controlplane.DefaultConfig`): PREPARE acks within 10s (warm-up dials with a 5s timeout); START acks by `start_at − 500ms` with `start_at = now + 2s`; RATE acks by `effective_at − 500ms` with `effective_at = now + 2s`; STOP acks within `drain_timeout + 30s + 2s`, the 30s being the worker's budget to deliver its final snapshot before acking. A missed STOP deadline aborts the run too (§8.1).
- **Re-sends.** Every member subscribes to the same subject, so the controller re-publishes an unacked command to all of them, every 500ms doubling to at most 4s, with the **same `cmd_seq`**. A worker that already answered replays its cached ack, which the controller drops as a duplicate.
- `start_at` is the only wall-clock value the controller produces. It takes one `time.Now()` reading and derives both the wall-clock barrier and the run's end on its monotonic clock (`t_0 + duration`).
- `final_seq` in the STOP ack tells the aggregator exactly when a worker's stream is complete.

### 6.3 Dead-man's switch
- **Worker side:** if a worker goes 5s without a controller heartbeat for its run (`DeadManTimeout`), it stops dispatching, drains, publishes a final snapshot marked `final=true, reason=deadman`, and leaves the run. The switch is armed at PREPARE, and once it trips it stays tripped.
- **Stopping gracefully** (STOP, dead-man, SIGTERM): requests intended before the stop are still released, including any the dispatcher is behind on. Queued and in-flight requests then drain for up to `drain_timeout`, so a stall in progress at the stop is still measured.
- **Invariant:** `DeadManTimeout (5s) < lease TTL (10s)`. Workers stop before a new controller can take the lease, so two controllers can never be driving load for the same run.
- **Controller side:** a worker silent for 5s on `lf.worker.<id>.hb`, or naming another run there, is marked lost while the run is between PREPARING and the end of STOP. The controller sends STOP to the rest and records the run ABORTED with verdict **INVALID** (§8.3).
- The controller publishes heartbeats only while the heartbeat gate is open (§3.2). If more than `DeadManTimeout − 1s` passes without one being published while the run is live, it assumes the workers may have tripped and aborts the run.
- Heartbeats carry the fence token. A heartbeat with a token lower than the highest seen is ignored, so it does not count toward keeping the worker running.

### 6.4 Securing NATS
PREPARE carries credentials (§6.1) and commands start load, so a deployment outside one trusted host should run NATS with TLS, authentication and permissions. `internal/natsconn` opens the connection for both the controller and the workers:

| Flag | Environment | Meaning |
|---|---|---|
| `-nats` | `LF_NATS_URL` | Server URL. `tls://` requires TLS, checked against the system's CAs |
| `-nats-ca` | `LF_NATS_CA` | PEM file of the CAs that sign the server's certificate. Setting it requires TLS |
| `-nats-nkey` | `LF_NATS_NKEY` | File with this process's NKey user seed. The seed signs the server's challenge and is never sent |

- **No downgrade.** Once TLS is asked for, a server that does not offer it is refused, on reconnects too. A connection that leaves the host without TLS is allowed, but logs a warning at startup.
- **Permissions** are in `deploy/nats/nats.conf`, which the tests load as shipped (`internal/natstest`), so a protocol change that needs a new subject fails there. The controller may publish `lf.run.*.cmd`, `lf.run.*.hb` and `lf.worker.*.clock`, and subscribe to `lf.worker.*.hb` and its reply inboxes. A worker may subscribe to `lf.run.*.cmd`, `lf.run.*.hb` and its own `lf.worker.<id>.clock`, publish its own `lf.worker.<id>.hb`, and answer messages it received. So a worker cannot issue a command, pass for another worker in a heartbeat or a clock reply, or read another's acks.
- **What a worker's key still allows.** Every worker receives every run's PREPARE, headers included, because all subscribe to `lf.run.*.cmd`. The `worker_id` inside an ack is not tied to the key either, so a compromised worker could forge another's ack on a command they both received.
- **Replies.** `allow_responses` is raised from the default of one per message to 64, because the controller re-sends a command on one reply subject and a worker replays its cached ack each time (§6.2).
- **A refused subscription fails at startup.** NATS reports it asynchronously, so a worker started with another worker's key would look ready while hearing nothing. Both binaries check after subscribing (`natsconn.CheckPermissions`) and exit. A permission removed later is only logged; the run then fails safe through a missing ack or the dead-man's switch.
- **Reconnects** continue after repeated authentication errors, so a process recovers once the server accepts its key again. Its public key is fixed at startup: switching to a new seed needs a restart.
- **Local use:** `deploy/nats/gen-dev-keys.sh` writes a throwaway CA, server certificate and keys to `.cache/nats`, and `deploy/compose/docker-compose.nats-tls.yml` overlays the compose stack with them.

## 7. Open questions
- **Recovering a run that only needed its verdict.** A run found orphaned in STOPPING with every `final_seq` recorded is aborted (§8.6), although its data may be complete. Resuming finalization and computing the real verdict is possible but would need every recorded ack re-checked; deferred.
- ~~Exactly-once versus at-least-once snapshot ingestion~~: resolved, at-least-once with deduplication in Postgres (§4.4).
- ~~Clock-sync requirement for workers~~: resolved, the controller measures each worker's offset with clock probes after PREPARE and the spread is a verdict signal (§5, §6.1). Running chrony (or another NTP client) on worker hosts is still recommended: it is what keeps the spread small, and the probes only report it.
- ~~Secrets on NATS~~: resolved, NATS can run with TLS, NKeys and per-worker permissions (§6.4). It is opt-in: the local stack stays plaintext. Kafka, Redis and Postgres connections are not covered; Kafka and Redis have no TLS option yet, and neither carries a header value.
- **Redirects.** The workers' HTTP client follows redirects, as it always has: a 301, 302 or 303 answering a POST is followed as a GET without the body, and Go drops `Authorization` and `Cookie` when following a redirect to a host other than the original or its subdomains. Whether a run should follow redirects at all, or count a 3xx as a result, is undecided.
- **Clock drift during a run.** Offsets are measured before START and widened by any step up to START. A clock that steps or slews after START no longer affects `t_0`, which is fixed on the monotonic clock then, but it does skew the snapshot interval labels. Those are labels only (§4.2); nothing measures them yet.
- ~~Whether DEGRADED thresholds should come from each host's calibration profile~~: resolved for worker CPU and dispatch lag, which each PREPARE ack's calibration evidence bounds per worker (§5, §6.1, §9). For lag only the VALID bound moves: a profile measures nothing between the default VALID and DEGRADED bounds.
- ~~Worker CPU p95 is unmeasured~~: resolved, per-snapshot CPU in snapshot version 3 (§4.3, §4.5).
- ~~Achieved ÷ target rate needs a dispatch window~~: resolved, per-snapshot `dispatch_ns` in snapshot version 4 (§4.3, §4.5, §5). The window ends at the end of the schedule or the last overdue release, whichever is later, so a slow dispatcher scores below 1 and a drain, a stall or a stop scores nothing against it.
- ~~RATE and the achieved-rate denominator~~: resolved, RATE is implemented (§4.2, §6.1, §8.1) and snapshot version 5 carries each snapshot's expected releases (`expected_mreq`), which the verdict sums instead of multiplying the configured rate by the window (§4.3, §4.5, §5).
- **Ramp profiles.** A rate can be changed only by step requests (`POST /runs/{id}/rate`). A ramp in the run config would be a series of RATEs the driver sends on a timetable; nothing produces one yet.

## 8. Control plane (`internal/controlplane`, `cmd/controlplane`)

`cmd/controlplane` only parses flags (`-pg`, `-redis`, `-nats`, `-nats-ca`, `-nats-nkey` (§6.4), `-listen`, and the required safety limits `-max-rate-per-worker`, `-max-total-rate`, `-max-duration`, `-max-workers`), runs migrations and wires the dependencies. Any number of controllers can share one Postgres, Redis and NATS: each run is driven by whichever controller holds its lease.

### 8.1 Run driver
1. **Create** (`POST /runs`): validate the shape (400), the safety limits (422), and that every listed worker sent a heartbeat within 5s naming no run (409). Then draw a fence token, take the lease, and only then insert the PENDING run, so a run never exists without a lease holder. Renewals start at once.
2. **PREPARING:** heartbeats start (workers arm their dead-man's switch on PREPARE), then PREPARE `cmd_seq=1` with the full config held in memory (the stored one is redacted, §6.1). Each ack is recorded as it arrives (`RecordPrepareAck`). Any NACK, an ack with another status or a missing or wrong `request_digest` (protocol violations), or a missed deadline aborts.
3. **Clock probes** to every member (§6.1); a stop request meanwhile aborts, as during PREPARE. Then **READY**, and START `cmd_seq=2` with the barrier (§6.2). All armed: **RUNNING**, and each member's clock offset is recorded with its START clock step.
4. Wait on the monotonic clock until `t_0 + duration`, or a stop request. Meanwhile, apply rate requests oldest first, found at once if made on this controller and by polling every `StopPoll` otherwise. For each: if `effective_at = now + RateLead` plus `RateAckMargin` would not fall before the end of the run, or the rate breaks the safety limits, record it skipped with the reason (`rate_skipped`) and send nothing. Otherwise take the next `cmd_seq` (logged first), mark the request taken under the fence and log a `rate_change` event with `cmd_seq`, rate and `effective_at`, then send RATE and wait for every `scheduled` ack (§6.1). While it waits, the end of the run and a stop request are handled up to `RateLead − RateAckMargin` late; the workers end their own schedules on time regardless. A request still pending at STOP is never sent.
5. **STOPPING:** STOP with the next `cmd_seq`. Each `stopped` ack's `final_seq` is recorded once (`RecordStopAck`; a contradiction is a protocol violation and the run continues to its now-INVALID verdict). A NACK or a missed deadline aborts. Heartbeats stop once every worker has acked.
6. **Finalization and verdict** (§8.4), then **COMPLETED** in one fenced write, and the lease is released.

**Abort path** (from any non-terminal state): STOP to every member not already lost (unless the run is PENDING, or a STOP deadline already passed), mark lost workers, set `finalize_requested` if PREPARE was ever sent, and record ABORTED / INVALID. `verdict_detail` is the full health result with `Aborted` set plus `abort_reason`.

**Losing the run:** a refused renewal, a renewal that keeps failing for a whole TTL, or any guarded write returning `ErrStaleFence` or `ErrStateConflict` makes the driver stop heartbeats, send no further command, attempt no further write, and release the lease (a compare-and-delete, harmless if another controller holds it). If the run is still non-terminal, the orphan sweep recovers it (§8.6).

### 8.2 Leases and heartbeats
Renewal every 3s, heartbeat every 1s gated as in §3.2. Every command, heartbeat and guarded write carries the lease's token.

### 8.3 Worker liveness
The controller subscribes to `lf.worker.*.hb` and keeps each worker's last receipt time (monotonic) and the run it named. A payload whose `worker_id` does not match its subject is ignored, so one worker cannot keep another alive. Validation uses it to refuse unseen or busy workers; a running driver checks its members every 250ms (§6.3).

### 8.4 Finalization and verdict
After every STOP ack the driver waits for `run_results`. If the aggregator has not finalized the run on its own within 30s, the driver sets `finalize_requested` and keeps waiting. **A run is never recorded COMPLETED without a result**: an aggregator outage leaves it in STOPPING, with the lease held, until the aggregator is back. Once the result exists, a final snapshot ending `deadman` or `shutdown` aborts the run (§5); otherwise `VerdictInputs` → `health.Evaluate` → `Transition(STOPPING → COMPLETED, verdict, verdict_detail)`.

### 8.5 HTTP API
| Endpoint | Behaviour |
|---|---|
| `POST /runs` | Body: `id` (optional), `workers`, `method`, `target_url`, `headers` (optional), `body` (optional UTF-8 text) or `body_base64` (optional, never both), `rate_per_worker`, `duration_ms`, `max_in_flight`, `queue_depth`, `request_timeout_ms`, `drain_timeout_ms`, `thresholds`. The rate is **per worker**; the stored config is the PREPARE payload with sensitive header values redacted (§6.1). The body may be up to 6 × 256 KiB + 1 MiB, so a request body at its limit fits even fully JSON-escaped. 202 with the run's ID. |
| `POST /runs/{id}/rate` | Body: `rate_per_worker`. 202 with `rate_request_id`. Writes a `run_rate_requests` row **without a fence**, like a stop request, so any controller instance can take it; the driver applies it (§8.1), and the run's events show whether it was sent (`rate_change`) or skipped (`rate_skipped`). 400 for a bad body or rate, 404 unknown, 409 if the run is not RUNNING, 422 if the rate breaks the safety limits or exceeds a member's calibrated capacity (refused here so a worker's NACK does not abort the run). |
| `POST /runs/{id}/stop` | 202. Writes `runs.stop_requested_at` **without a fence** (drawing a token would fence out the driver); any controller instance can take it. The driver sees it at once if local, else within 1s by polling, logs a fenced `stop_requested` event, and stops: RUNNING → STOPPING → COMPLETED, or ABORTED before START. 404 unknown, 409 terminal. |
| `GET /runs/{id}` | State, config, workers, events. **Results only once the run has its verdict**, always carrying it; an INVALID run's numbers are under `diagnostics`, never `results`. |
| `GET /runs/{id}/live` | The aggregator's Redis progress hash, falling back to `store.RunProgress`. Always `provisional: true, verdict: "PENDING"`, whatever the cache holds; the verdict is only read from Postgres. |

### 8.6 Orphan recovery and shutdown
- **Orphan sweep**, at startup and every LeaseTTL: each non-terminal run with no lease holder (its controller crashed, or gave the run up after losing its lease) is taken under a new, higher token. Recovery reads the run's redacted config, which is enough to stop it but can never be sent as a PREPARE (§6.1). The controller writes `recovered`, continues at `MaxCmdSeq + 1`, sends STOP (workers that restarted stay silent, which is tolerated), sets `finalize_requested` and records ABORTED / INVALID. This includes a run found in STOPPING whose STOP acks were all recorded: it is aborted rather than finalized (a deliberate choice, see §7).
- **SIGTERM:** the controller aborts every run it drives with reason `controller_shutdown` (STOP, then ABORTED / INVALID), within `-shutdown-timeout`.

## 9. Calibration (`internal/calibrate`, `cmd/calibrate run`)

A profile records what one host can generate while staying within the verdict engine's **VALID** bounds, so a worker never accepts a rate at which its own measurement would degrade.

```
calibrate run -host-class NAME [-out profile.json] [-pg DSN] [-target URL]
```

1. **Jitter baseline.** The real engine, with the HTTP client a worker uses, runs at 100 req/s for 20s on the idle generator. Dispatch lag p50 / p99 / p999 / max is what the host adds to every schedule before any load.
2. **Capacity ramp.** 500, 1000, 2000, … req/s (`-start-rate`, `-factor`, up to `-max-rate`), 10s per step, with a 2s pause between measurements. A step passes only if dispatch-lag p99 ≤ 1ms, `generator_dropped` = 0 and process CPU ≤ 70%: the VALID bounds of §5. The ramp stops at the first failing step. **Capacity is the last passing rate**, never interpolated, and 0 if the first step failed. If every step passed, capacity is at least `-max-rate` and the output says so.
3. **CPU** is the process's user + system time (`getrusage`) over the step, including its drain, divided by elapsed monotonic time × GOMAXPROCS. It is measured through `internal/procstat`, the same code workers use for their per-snapshot CPU (§4.3), so the bound calibration applies and the one the verdict applies are the same quantity. It is only measured on unix; elsewhere calibration fails rather than leave the CPU limit unjudged.
4. **Target.** By default a zero-latency stub runs in the same process on loopback. It shares the CPU with the generator, so capacity is **conservative**. `-target URL` calibrates against an external stub (`calibrate serve`) instead; the profile records which.

**The profile** (JSON, `MethodVersion` 1) holds the host class, hostname, CPU count, GOMAXPROCS, Go version, target, jitter, limits, every step and `measured_at`. It is written to `-out` and/or appended to `calibration_profiles`. `MethodVersion` changes whenever the method does, and a worker refuses a profile with another version.

**Workers** load a profile with `-profile`. A worker refuses to start if the profile was measured with a different CPU count or GOMAXPROCS, or if its capacity is 0 (that host cannot generate load within the VALID bounds). Otherwise it reports the capacity in every PREPARE ack (`run_workers.capacity_rps`, shown by `GET /runs/{id}`) and NACKs any rate above it (§6.1). Without a profile, capacity stays `null` and only the rate cap applies.

**CPU evidence.** A worker also reports the profile's CPU evidence in every PREPARE ack (`calibration`, stored in `run_workers.calibration_*`, migration 0008): `pass_pct`, the CPU of the capacity step, and `strain_pct`, the CPU of the first failing step if it failed on dispatch lag or drops (absent if it failed on the CPU bound or every step passed). Every step is judged again with the stop rule against the profile's own limits, not read from its `failed` text, and the last passing step must be the profile's capacity; a worker refuses a profile where it is not. The verdict derives the worker's CPU bounds from `strain_pct` (§5). The profile travels with the worker, not through `calibration_profiles`, so a run is judged on the profile the worker actually enforced its capacity with.

**Lag evidence.** The same ack carries the profile's dispatch-lag evidence (`calibration.lag`, stored in `run_workers.calibration_jitter_*_us` and `calibration_pass_lag_p99_us`, migration 0009): the jitter baseline's p50 / p99 / p999 / max and the capacity step's lag p99. A worker refuses a profile with no jitter baseline (nothing released) or with jitter percentiles out of order. The verdict derives the worker's VALID lag bound from the jitter p99 and the capacity step's p99 (§5); the rest is recorded for audit. Measuring did not change, so `MethodVersion` stays 1: every existing profile already holds this evidence.

Calibrate on an otherwise idle host: anything else using its CPU lowers the measured capacity.
