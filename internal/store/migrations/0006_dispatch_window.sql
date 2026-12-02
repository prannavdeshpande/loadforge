-- 0006_dispatch_window: the dispatch window per snapshot and its sum per run
-- (design.md §4.3, §4.4, §4.5, §5). Snapshot version 4.
-- Never edit this file once applied; add 0007_*.sql instead.
--
-- dispatch_ns is the part of a snapshot's interval, on the worker's
-- monotonic clock, during which its dispatcher was keeping to its schedule:
-- it excludes time before t0 and the drain after the last release, so it
-- never exceeds interval_ns. It is NULL only on rows stored before this
-- migration (versions 2 and 3), which did not report it.
ALTER TABLE run_snapshots
    ADD COLUMN dispatch_ns bigint CHECK (dispatch_ns >= 0),
    ADD CONSTRAINT run_snapshots_dispatch_within_interval CHECK (dispatch_ns <= interval_ns);

-- dispatch_ns_total sums dispatch_ns over every snapshot the result merged.
-- The achieved ÷ target rate signal is intended / (per-worker rate *
-- dispatch_ns_total / 1e9). NULL means unmeasured: a merged snapshot had no
-- dispatch_ns.
ALTER TABLE run_results
    ADD COLUMN dispatch_ns_total bigint CHECK (dispatch_ns_total >= 0);
