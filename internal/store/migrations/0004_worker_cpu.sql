-- 0004_worker_cpu: worker CPU per snapshot and its p95 per run
-- (design.md §4.3, §4.4, §4.5, §5). Snapshot version 3.
-- Never edit this file once applied; add 0005_*.sql instead.
--
-- Each snapshot carries the worker process's CPU time over a window on its
-- monotonic clock, and its GOMAXPROCS: CPU percent is
-- cpu_ns / (cpu_window_ns * gomaxprocs) * 100, the quantity calibration
-- bounds. cpu_window_ns = 0 means the worker had no reading. The columns
-- are NULL only on rows stored before this migration (version 2), which
-- carry no CPU data at all.
ALTER TABLE run_snapshots
    ADD COLUMN cpu_ns        bigint CHECK (cpu_ns >= 0),
    ADD COLUMN cpu_window_ns bigint CHECK (cpu_window_ns >= 0),
    ADD COLUMN gomaxprocs    bigint CHECK (gomaxprocs >= 1),
    ADD CONSTRAINT run_snapshots_cpu_needs_window CHECK (cpu_window_ns > 0 OR cpu_ns = 0),
    ADD CONSTRAINT run_snapshots_cpu_all_or_none CHECK (
        (cpu_ns IS NULL) = (cpu_window_ns IS NULL) AND (cpu_ns IS NULL) = (gomaxprocs IS NULL));

-- cpu_p95_pct is the highest per-worker nearest-rank p95 of CPU percent
-- over the snapshots that released requests. NULL means unmeasured: a
-- worker that released requests had a snapshot without a reading, or no
-- worker released any. cpu_samples is how many snapshots it was read from.
ALTER TABLE run_results
    ADD COLUMN cpu_p95_pct double precision CHECK (cpu_p95_pct >= 0),
    ADD COLUMN cpu_samples bigint NOT NULL DEFAULT 0 CHECK (cpu_samples >= 0);
