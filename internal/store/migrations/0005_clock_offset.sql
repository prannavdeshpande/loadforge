-- 0005_clock_offset: the error bound on each worker's measured clock offset
-- (design.md §3.1, §5, §6.1). Never edit this file once applied; add
-- 0006_*.sql instead.
--
-- The controller measures clock_offset_ns (the worker's wall clock minus
-- its own) with clock probes after PREPARE. clock_offset_err_ns bounds the
-- estimate's error: half the best probe's round trip, widened by any step
-- in the worker's wall clock before START. The true offset lies within
-- clock_offset_ns ± clock_offset_err_ns. Both are NULL (unmeasured) or
-- neither is; rows from before this migration have no offset at all.
ALTER TABLE run_workers
    ADD COLUMN clock_offset_err_ns bigint CHECK (clock_offset_err_ns >= 0),
    ADD CONSTRAINT run_workers_clock_offset_with_err CHECK (
        (clock_offset_ns IS NULL) = (clock_offset_err_ns IS NULL));
