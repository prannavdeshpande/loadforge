-- 0009_worker_lag_calibration: verdict dispatch-lag bounds from each
-- worker's calibration profile, and each worker's own dispatch-lag p99
-- (design.md §3.1, §4.5, §5, §6.1, §9).
-- Never edit this file once applied; add 0010_*.sql instead.
--
-- A calibrated worker's PREPARE ack carries its profile's dispatch-lag
-- evidence, in microseconds: the jitter baseline (p50, p99, p999, max; the
-- idle scheduler at a low rate) and the capacity step's dispatch-lag p99.
-- The verdict engine derives the worker's VALID lag bound from the jitter
-- p99 and the capacity step's p99. All NULL means no lag evidence (an
-- uncalibrated worker, or one from before this migration): the default
-- bounds apply. Lag evidence needs the profile identity of migration 0008.
ALTER TABLE run_workers
    ADD COLUMN calibration_jitter_p50_us   bigint CHECK (calibration_jitter_p50_us BETWEEN 0 AND 60000000),
    ADD COLUMN calibration_jitter_p99_us   bigint CHECK (calibration_jitter_p99_us BETWEEN 0 AND 60000000),
    ADD COLUMN calibration_jitter_p999_us  bigint CHECK (calibration_jitter_p999_us BETWEEN 0 AND 60000000),
    ADD COLUMN calibration_jitter_max_us   bigint CHECK (calibration_jitter_max_us BETWEEN 0 AND 60000000),
    ADD COLUMN calibration_pass_lag_p99_us bigint CHECK (calibration_pass_lag_p99_us BETWEEN 0 AND 60000000),
    ADD CONSTRAINT run_workers_lag_calibration_all_or_none CHECK (
        (calibration_jitter_p99_us IS NULL) = (calibration_jitter_p50_us IS NULL) AND
        (calibration_jitter_p99_us IS NULL) = (calibration_jitter_p999_us IS NULL) AND
        (calibration_jitter_p99_us IS NULL) = (calibration_jitter_max_us IS NULL) AND
        (calibration_jitter_p99_us IS NULL) = (calibration_pass_lag_p99_us IS NULL)),
    ADD CONSTRAINT run_workers_lag_calibration_needs_profile CHECK (
        calibration_jitter_p99_us IS NULL OR calibration_host_class IS NOT NULL),
    ADD CONSTRAINT run_workers_lag_calibration_jitter_ordered CHECK (
        calibration_jitter_p50_us <= calibration_jitter_p99_us AND
        calibration_jitter_p99_us <= calibration_jitter_p999_us AND
        calibration_jitter_p999_us <= calibration_jitter_max_us);

-- lag_p99_by_worker is each member's own dispatch-lag p99, in
-- microseconds, read from that worker's merged lag histogram, as a JSON
-- object of worker_id to p99, for the members that released requests. Set
-- exactly when the run released requests; NULL on results written before
-- this migration, which recorded only the merged p99 (lag_p99_us). The
-- merged p99 is not bounded by the per-worker values: each quantile's rank
-- is rounded to the nearest count, so it can exceed all of them.
ALTER TABLE run_results
    ADD COLUMN lag_p99_by_worker jsonb CHECK (jsonb_typeof(lag_p99_by_worker) = 'object'),
    ADD CONSTRAINT run_results_lag_by_worker_needs_release CHECK (lag_p99_by_worker IS NULL OR intended > 0);
