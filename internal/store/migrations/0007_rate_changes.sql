-- 0007_rate_changes: mid-run rate changes (RATE) and the expected release
-- count that keeps achieved ÷ target rate correct across them (design.md
-- §3.1, §4.2, §4.3, §4.5, §5, §6.1, §8.5). Snapshot version 5.
-- Never edit this file once applied; add 0008_*.sql instead.
--
-- expected_mreq is how many releases the worker's schedule called for
-- during the snapshot's dispatch window, in thousandths of a request: the
-- integral of its schedule rate over dispatch_ns, so it is 0 whenever
-- dispatch_ns is. target_mrate is the schedule's latest rate, in
-- milli-requests per second. Both are NULL only on rows stored before this
-- migration (versions 2 to 4), which did not report them.
ALTER TABLE run_snapshots
    ADD COLUMN expected_mreq bigint CHECK (expected_mreq >= 0),
    ADD COLUMN target_mrate bigint CHECK (target_mrate > 0),
    ADD CONSTRAINT run_snapshots_expected_needs_window CHECK (expected_mreq = 0 OR dispatch_ns > 0);

-- expected_mreq_total sums expected_mreq over every snapshot the result
-- merged. The achieved ÷ target rate signal is intended /
-- (expected_mreq_total / 1000). NULL means unmeasured: a merged snapshot had
-- no expected_mreq.
ALTER TABLE run_results
    ADD COLUMN expected_mreq_total bigint CHECK (expected_mreq_total >= 0);

-- A request to change a running run's per-worker rate (POST
-- /runs/{id}/rate). It is written without a fence, like stop_requested_at,
-- so any controller can accept it; the run's driver takes the oldest
-- pending one under its fence, sends RATE, and records taken_at and the
-- command's cmd_seq, or taken_at and skipped_reason if it could not be
-- applied (too close to the end of the run).
CREATE TABLE run_rate_requests (
    id              bigserial        PRIMARY KEY,
    run_id          text             NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    rate_per_worker double precision NOT NULL CHECK (rate_per_worker > 0 AND rate_per_worker < 'Infinity'),
    requested_at    timestamptz      NOT NULL DEFAULT now(),
    taken_at        timestamptz,
    cmd_seq         bigint           CHECK (cmd_seq > 0),
    skipped_reason  text,
    -- Taken means either sent (cmd_seq) or skipped (a reason), never both.
    CHECK ((taken_at IS NULL AND cmd_seq IS NULL AND skipped_reason IS NULL)
        OR (taken_at IS NOT NULL AND (cmd_seq IS NULL) <> (skipped_reason IS NULL)))
);

CREATE INDEX run_rate_requests_pending ON run_rate_requests (run_id, id) WHERE taken_at IS NULL;
