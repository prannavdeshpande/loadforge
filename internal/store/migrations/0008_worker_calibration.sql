-- 0008_worker_calibration: verdict CPU bounds from each worker's
-- calibration profile (design.md §3.1, §5, §6.1, §9).
-- Never edit this file once applied; add 0009_*.sql instead.
--
-- A calibrated worker's PREPARE ack names the profile it loaded and carries
-- its CPU evidence: the CPU of the capacity step (calibration_pass_pct) and,
-- if the ramp stopped on dispatch lag or drops, the CPU at which it did
-- (calibration_strain_pct). The verdict engine derives the worker's CPU
-- bounds from the strain point. All NULL means uncalibrated: the default
-- bounds apply. The profile is identified, not referenced: a worker loads
-- its profile from a file, which need not be in calibration_profiles.
ALTER TABLE run_workers
    ADD COLUMN calibration_host_class   text CHECK (calibration_host_class ~ '^[A-Za-z0-9_-]{1,64}$'),
    ADD COLUMN calibration_measured_at  timestamptz,
    ADD COLUMN calibration_pass_pct     double precision CHECK (calibration_pass_pct >= 0),
    ADD COLUMN calibration_strain_pct   double precision CHECK (calibration_strain_pct >= 0),
    ADD CONSTRAINT run_workers_calibration_all_or_none CHECK (
        (calibration_host_class IS NULL) = (calibration_measured_at IS NULL) AND
        (calibration_host_class IS NULL) = (calibration_pass_pct IS NULL)),
    ADD CONSTRAINT run_workers_calibration_strain_needs_profile CHECK (
        calibration_strain_pct IS NULL OR calibration_host_class IS NOT NULL);

-- cpu_p95_by_worker is each member's own CPU p95, as a JSON object of
-- worker_id to percent, for the members that released requests, so each
-- worker is judged against its own bounds. NULL exactly when cpu_p95_pct is
-- NULL (unmeasured), and on results written before this migration, which
-- recorded only the highest.
ALTER TABLE run_results
    ADD COLUMN cpu_p95_by_worker jsonb CHECK (jsonb_typeof(cpu_p95_by_worker) = 'object'),
    ADD CONSTRAINT run_results_cpu_by_worker_needs_p95 CHECK (cpu_p95_by_worker IS NULL OR cpu_p95_pct IS NOT NULL);
