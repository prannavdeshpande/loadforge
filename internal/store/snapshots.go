package store

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"

	"github.com/loadforge/loadforge/internal/transport"
)

// These writes are made by the aggregator, which holds no run lease. They
// are safe without fencing because each is idempotent or monotonic:
// snapshots and rejects are deduplicated on their natural keys, run_seconds
// only moves to a merge of at least as many snapshots, and run_results is
// written once.

// Counts are the per-interval counters of a snapshot, summed when merged.
type Counts struct {
	Intended, OK, Err, Timeout, Dropped, Unfinished, Clamped int64
}

// Add adds o to c.
func (c *Counts) Add(o Counts) {
	c.Intended += o.Intended
	c.OK += o.OK
	c.Err += o.Err
	c.Timeout += o.Timeout
	c.Dropped += o.Dropped
	c.Unfinished += o.Unfinished
	c.Clamped += o.Clamped
}

// Hists are HDR V2 compressed histograms (the interchange encoding), kept
// opaque here: internal/aggregator decodes and merges them.
type Hists struct {
	Latency, Lag, SendDelay []byte
}

func (h Hists) complete() bool { return len(h.Latency) > 0 && len(h.Lag) > 0 && len(h.SendDelay) > 0 }

// Percentiles are read from a merged latency histogram, in microseconds.
// They are never averaged.
type Percentiles struct {
	P50, P90, P99, P999, Max int64
	LagP99                   int64 // from the merged dispatch-lag histogram
}

// CPU is a snapshot's worker CPU reading (design.md §4.3): NS of process
// CPU time over WindowNS on the worker's monotonic clock, with GOMAXPROCS
// processors. WindowNS = 0 means no reading. Rows stored before snapshot
// version 3 read as all zero.
type CPU struct {
	NS, WindowNS, GOMAXPROCS int64
}

// SnapshotRow is one ingested worker snapshot.
type SnapshotRow struct {
	RunID, WorkerID string
	Seq             uint64
	// Wall-clock labels, unix ns, for display only.
	IntervalStartNS, IntervalEndNS int64
	// IntervalNS is the interval's length on the worker's monotonic clock.
	IntervalNS int64
	// DispatchNS is the part of IntervalNS during which the worker's
	// dispatcher was keeping to its schedule (snapshot version 4). Nil only
	// on rows stored before migration 0006, which did not report it.
	DispatchNS *int64
	// ExpectedMReq is how many releases the schedule called for during
	// DispatchNS, in thousandths of a request, and TargetMRate the
	// schedule's latest rate in milli-requests per second (snapshot version
	// 5). Nil only on rows stored before migration 0007.
	ExpectedMReq *int64
	TargetMRate  *int64
	Counts
	Hists
	CPU    CPU
	Final  bool
	Reason string // set iff Final
}

// InsertSnapshot stores a snapshot unless (run_id, worker_id, seq) is
// already stored. It reports whether this call stored it, so redelivery
// from Kafka is counted once.
func (s *Store) InsertSnapshot(ctx context.Context, r SnapshotRow) (bool, error) {
	if !r.Hists.complete() {
		return false, errors.New("store: snapshot without its three histograms")
	}
	if r.Final != (r.Reason != "") {
		return false, errors.New("store: a reason must be set on the final snapshot and only there")
	}
	if r.CPU.GOMAXPROCS < 1 {
		return false, fmt.Errorf("store: snapshot %s/%s/%d has gomaxprocs %d", r.RunID, r.WorkerID, r.Seq, r.CPU.GOMAXPROCS)
	}
	if r.DispatchNS == nil || *r.DispatchNS < 0 || *r.DispatchNS > r.IntervalNS {
		return false, fmt.Errorf("store: snapshot %s/%s/%d: dispatch_ns %v outside [0, interval_ns %d]",
			r.RunID, r.WorkerID, r.Seq, r.DispatchNS, r.IntervalNS)
	}
	if r.ExpectedMReq == nil || *r.ExpectedMReq < 0 || (*r.DispatchNS == 0 && *r.ExpectedMReq != 0) {
		return false, fmt.Errorf("store: snapshot %s/%s/%d: expected_mreq %v with dispatch_ns %d",
			r.RunID, r.WorkerID, r.Seq, r.ExpectedMReq, *r.DispatchNS)
	}
	if r.TargetMRate == nil || *r.TargetMRate < 1 {
		return false, fmt.Errorf("store: snapshot %s/%s/%d: target_mrate %v is not positive", r.RunID, r.WorkerID, r.Seq, r.TargetMRate)
	}
	var reason *string
	if r.Reason != "" {
		reason = &r.Reason
	}
	tag, err := s.pool.Exec(ctx, `INSERT INTO run_snapshots (run_id, worker_id, seq,
			interval_start_ns, interval_end_ns, interval_ns,
			intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, final, reason,
			cpu_ns, cpu_window_ns, gomaxprocs, dispatch_ns, expected_mreq, target_mrate)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)
		ON CONFLICT (run_id, worker_id, seq) DO NOTHING`,
		r.RunID, r.WorkerID, r.Seq, r.IntervalStartNS, r.IntervalEndNS, r.IntervalNS,
		r.Intended, r.OK, r.Err, r.Timeout, r.Dropped, r.Unfinished, r.Clamped,
		r.Latency, r.Lag, r.SendDelay, r.Final, reason,
		r.CPU.NS, r.CPU.WindowNS, r.CPU.GOMAXPROCS, *r.DispatchNS, *r.ExpectedMReq, *r.TargetMRate)
	if err != nil {
		return false, fmt.Errorf("store: insert snapshot %s/%s/%d: %w", r.RunID, r.WorkerID, r.Seq, err)
	}
	return tag.RowsAffected() == 1, nil
}

// snapshotColumns are read by scanSnapshot. Version 2 rows have NULL CPU
// columns, which read as no reading; rows before version 4 have a NULL
// dispatch_ns, and rows before version 5 NULL expected_mreq and
// target_mrate, which read as nil.
const snapshotColumns = `run_id, worker_id, seq, interval_start_ns, interval_end_ns, interval_ns,
	intended, ok, err, timeout, dropped, unfinished, clamped,
	latency_hist, lag_hist, send_delay_hist, final, coalesce(reason, ''),
	coalesce(cpu_ns, 0), coalesce(cpu_window_ns, 0), coalesce(gomaxprocs, 0), dispatch_ns, expected_mreq, target_mrate`

func scanSnapshot(row pgx.Row) (SnapshotRow, error) {
	var r SnapshotRow
	err := row.Scan(&r.RunID, &r.WorkerID, &r.Seq, &r.IntervalStartNS, &r.IntervalEndNS, &r.IntervalNS,
		&r.Intended, &r.OK, &r.Err, &r.Timeout, &r.Dropped, &r.Unfinished, &r.Clamped,
		&r.Latency, &r.Lag, &r.SendDelay, &r.Final, &r.Reason,
		&r.CPU.NS, &r.CPU.WindowNS, &r.CPU.GOMAXPROCS, &r.DispatchNS, &r.ExpectedMReq, &r.TargetMRate)
	return r, err
}

// SnapshotsForSeq returns every worker's snapshot for one second of a run,
// ordered by worker ID.
func (s *Store) SnapshotsForSeq(ctx context.Context, runID string, seq uint64) ([]SnapshotRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+snapshotColumns+` FROM run_snapshots
		WHERE run_id = $1 AND seq = $2 ORDER BY worker_id`, runID, seq)
	if err != nil {
		return nil, fmt.Errorf("store: snapshots for %s/%d: %w", runID, seq, err)
	}
	defer rows.Close()
	var out []SnapshotRow
	for rows.Next() {
		r, err := scanSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Reject is a Kafka message the aggregator could not accept.
type Reject struct {
	Topic           string
	Partition       int32
	Offset          int64
	Key             []byte
	RunID, WorkerID string // parsed from Key when well formed, else empty
	Error           string
}

// InsertReject records a rejected message once per (topic, partition,
// offset).
func (s *Store) InsertReject(ctx context.Context, r Reject) error {
	if r.Error == "" {
		return errors.New("store: reject without an error")
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO snapshot_rejects (topic, partition, kafka_offset, kafka_key, run_id, worker_id, error)
		VALUES ($1, $2, $3, $4, nullif($5, ''), nullif($6, ''), $7)
		ON CONFLICT (topic, partition, kafka_offset) DO NOTHING`,
		r.Topic, r.Partition, r.Offset, r.Key, r.RunID, r.WorkerID, r.Error)
	if err != nil {
		return fmt.Errorf("store: insert reject %s/%d/%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	return nil
}

// RejectCount counts the rejected messages attributed to a run.
func (s *Store) RejectCount(ctx context.Context, runID string) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM snapshot_rejects WHERE run_id = $1`, runID).Scan(&n)
	return n, err
}

// SecondRow is one second of a run, merged across workers.
type SecondRow struct {
	RunID           string
	Seq             uint64
	SnapshotsMerged int
	IntervalNSTotal int64 // sum of the merged snapshots' monotonic lengths
	Counts
	Hists
	Percentiles
}

// UpsertSecond writes a merged second unless the stored row was merged
// from more snapshots. Snapshots never change and only accumulate, so the
// row with more inputs is the newer one, and a slower aggregator cannot
// overwrite a fresher merge. It reports whether the row was written.
func (s *Store) UpsertSecond(ctx context.Context, r SecondRow) (bool, error) {
	if r.SnapshotsMerged <= 0 || !r.Hists.complete() {
		return false, errors.New("store: a merged second needs its snapshots and histograms")
	}
	tag, err := s.pool.Exec(ctx, `INSERT INTO run_seconds (run_id, seq, snapshots_merged, interval_ns_total,
			intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
		ON CONFLICT (run_id, seq) DO UPDATE SET
			snapshots_merged = EXCLUDED.snapshots_merged, interval_ns_total = EXCLUDED.interval_ns_total,
			intended = EXCLUDED.intended, ok = EXCLUDED.ok, err = EXCLUDED.err, timeout = EXCLUDED.timeout,
			dropped = EXCLUDED.dropped, unfinished = EXCLUDED.unfinished, clamped = EXCLUDED.clamped,
			latency_hist = EXCLUDED.latency_hist, lag_hist = EXCLUDED.lag_hist, send_delay_hist = EXCLUDED.send_delay_hist,
			p50_us = EXCLUDED.p50_us, p90_us = EXCLUDED.p90_us, p99_us = EXCLUDED.p99_us,
			p999_us = EXCLUDED.p999_us, max_us = EXCLUDED.max_us, lag_p99_us = EXCLUDED.lag_p99_us,
			updated_at = now()
		WHERE run_seconds.snapshots_merged <= EXCLUDED.snapshots_merged`,
		r.RunID, r.Seq, r.SnapshotsMerged, r.IntervalNSTotal,
		r.Intended, r.OK, r.Err, r.Timeout, r.Dropped, r.Unfinished, r.Clamped,
		r.Latency, r.Lag, r.SendDelay, r.P50, r.P90, r.P99, r.P999, r.Max, r.LagP99)
	if err != nil {
		return false, fmt.Errorf("store: upsert second %s/%d: %w", r.RunID, r.Seq, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Seconds lists a run's merged seconds in order.
func (s *Store) Seconds(ctx context.Context, runID string) ([]SecondRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT run_id, seq, snapshots_merged, interval_ns_total,
			intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us
		FROM run_seconds WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, fmt.Errorf("store: seconds for %s: %w", runID, err)
	}
	defer rows.Close()
	var out []SecondRow
	for rows.Next() {
		var r SecondRow
		if err := rows.Scan(&r.RunID, &r.Seq, &r.SnapshotsMerged, &r.IntervalNSTotal,
			&r.Intended, &r.OK, &r.Err, &r.Timeout, &r.Dropped, &r.Unfinished, &r.Clamped,
			&r.Latency, &r.Lag, &r.SendDelay, &r.P50, &r.P90, &r.P99, &r.P999, &r.Max, &r.LagP99); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ResultRow is a run's final merged result.
type ResultRow struct {
	RunID             string
	ExpectedSnapshots int64
	ReceivedSnapshots int64
	RejectedSnapshots int64
	IntervalNSTotal   int64
	Counts
	Hists
	Percentiles
	// CPUP95Pct is the highest per-worker p95 of CPU percent; nil means
	// unmeasured (design.md §4.5). CPUSamples is how many snapshots it was
	// read from.
	CPUP95Pct  *float64
	CPUSamples int64
	// CPUP95ByWorker is each member's own CPU p95, for the members that
	// released requests (migration 0008); nil exactly when CPUP95Pct is,
	// and its maximum is CPUP95Pct. Reads nil from a result written before
	// migration 0008.
	CPUP95ByWorker map[string]float64
	// LagP99ByWorker is each member's own dispatch-lag p99, in
	// microseconds, for the members that released requests (migration
	// 0009); set exactly when the run released requests. It does not bound
	// the merged LagP99, which can exceed every value in it. Reads nil from
	// a result written before migration 0009.
	LagP99ByWorker map[string]int64
	// DispatchNSTotal sums the merged snapshots' dispatch windows; nil
	// means unmeasured, because a merged snapshot had none (design.md §4.5).
	DispatchNSTotal *int64
	// ExpectedMReqTotal sums the merged snapshots' expected releases, in
	// thousandths of a request; nil means unmeasured, because a merged
	// snapshot had none (design.md §4.5).
	ExpectedMReqTotal *int64
}

// PutResult writes a run's final result. A result is written once; it
// reports false if one already exists, which is left unchanged.
func (s *Store) PutResult(ctx context.Context, r ResultRow) (bool, error) {
	if !r.Hists.complete() {
		return false, errors.New("store: a result needs its histograms")
	}
	if r.CPUSamples < 0 || (r.CPUP95Pct != nil && (*r.CPUP95Pct < 0 || r.CPUSamples == 0)) {
		return false, fmt.Errorf("store: result %s: CPU p95 %v from %d samples", r.RunID, r.CPUP95Pct, r.CPUSamples)
	}
	if err := checkCPUByWorker(r); err != nil {
		return false, err
	}
	if err := checkLagByWorker(r); err != nil {
		return false, err
	}
	if r.DispatchNSTotal != nil && *r.DispatchNSTotal < 0 {
		return false, fmt.Errorf("store: result %s: negative dispatch_ns_total %d", r.RunID, *r.DispatchNSTotal)
	}
	if r.ExpectedMReqTotal != nil && *r.ExpectedMReqTotal < 0 {
		return false, fmt.Errorf("store: result %s: negative expected_mreq_total %d", r.RunID, *r.ExpectedMReqTotal)
	}
	if r.ReceivedSnapshots > r.ExpectedSnapshots {
		return false, fmt.Errorf("store: %d snapshots received of %d expected", r.ReceivedSnapshots, r.ExpectedSnapshots)
	}
	tag, err := s.pool.Exec(ctx, `INSERT INTO run_results (run_id, expected_snapshots, received_snapshots, rejected_snapshots,
			interval_ns_total, intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us,
			cpu_p95_pct, cpu_samples, dispatch_ns_total, expected_mreq_total, cpu_p95_by_worker, lag_p99_by_worker)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27)
		ON CONFLICT (run_id) DO NOTHING`,
		r.RunID, r.ExpectedSnapshots, r.ReceivedSnapshots, r.RejectedSnapshots,
		r.IntervalNSTotal, r.Intended, r.OK, r.Err, r.Timeout, r.Dropped, r.Unfinished, r.Clamped,
		r.Latency, r.Lag, r.SendDelay, r.P50, r.P90, r.P99, r.P999, r.Max, r.LagP99,
		r.CPUP95Pct, r.CPUSamples, r.DispatchNSTotal, r.ExpectedMReqTotal, cpuByWorkerJSON(r.CPUP95ByWorker), lagByWorkerJSON(r.LagP99ByWorker))
	if err != nil {
		return false, fmt.Errorf("store: put result %s: %w", r.RunID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// GetResult reads a run's final result.
func (s *Store) GetResult(ctx context.Context, runID string) (ResultRow, error) {
	var r ResultRow
	err := s.pool.QueryRow(ctx, `SELECT run_id, expected_snapshots, received_snapshots, rejected_snapshots,
			interval_ns_total, intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us,
			cpu_p95_pct, cpu_samples, dispatch_ns_total, expected_mreq_total, cpu_p95_by_worker, lag_p99_by_worker
		FROM run_results WHERE run_id = $1`, runID).Scan(&r.RunID, &r.ExpectedSnapshots, &r.ReceivedSnapshots, &r.RejectedSnapshots,
		&r.IntervalNSTotal, &r.Intended, &r.OK, &r.Err, &r.Timeout, &r.Dropped, &r.Unfinished, &r.Clamped,
		&r.Latency, &r.Lag, &r.SendDelay, &r.P50, &r.P90, &r.P99, &r.P999, &r.Max, &r.LagP99,
		&r.CPUP95Pct, &r.CPUSamples, &r.DispatchNSTotal, &r.ExpectedMReqTotal, &r.CPUP95ByWorker, &r.LagP99ByWorker)
	if errors.Is(err, pgx.ErrNoRows) {
		return ResultRow{}, fmt.Errorf("%w: result for run %s", ErrNotFound, runID)
	}
	return r, err
}

// checkCPUByWorker requires a result's per-worker CPU p95 to agree with
// its highest: present exactly when it is, every value a non-negative
// number, every key a worker ID, and the maximum equal to CPUP95Pct.
func checkCPUByWorker(r ResultRow) error {
	if r.CPUP95Pct == nil {
		if len(r.CPUP95ByWorker) != 0 {
			return fmt.Errorf("store: result %s: per-worker CPU p95 without a run CPU p95", r.RunID)
		}
		return nil
	}
	var hi float64
	for w, v := range r.CPUP95ByWorker {
		if err := transport.ValidateID("worker_id", w); err != nil {
			return fmt.Errorf("store: result %s: per-worker CPU p95: %w", r.RunID, err)
		}
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("store: result %s: worker %s CPU p95 %v", r.RunID, w, v)
		}
		hi = max(hi, v)
	}
	if len(r.CPUP95ByWorker) == 0 || hi != *r.CPUP95Pct {
		return fmt.Errorf("store: result %s: per-worker CPU p95 %v does not have the run's highest %v", r.RunID, r.CPUP95ByWorker, *r.CPUP95Pct)
	}
	return nil
}

// checkLagByWorker requires a result's per-worker dispatch-lag p99 to be
// present exactly when requests were released, every key a worker ID and
// every value a lag a histogram can hold. It does not compare the values
// with the merged p99: the merged p99 can exceed all of them (each
// quantile's rank is rounded to the nearest count), and can be below the
// highest.
func checkLagByWorker(r ResultRow) error {
	if r.Intended == 0 {
		if len(r.LagP99ByWorker) != 0 {
			return fmt.Errorf("store: result %s: per-worker dispatch-lag p99 without a released request", r.RunID)
		}
		return nil
	}
	if len(r.LagP99ByWorker) == 0 {
		return fmt.Errorf("store: result %s: %d requests released but no per-worker dispatch-lag p99", r.RunID, r.Intended)
	}
	for w, v := range r.LagP99ByWorker {
		if err := transport.ValidateID("worker_id", w); err != nil {
			return fmt.Errorf("store: result %s: per-worker dispatch-lag p99: %w", r.RunID, err)
		}
		if v < 0 || v > transport.MaxLagUS {
			return fmt.Errorf("store: result %s: worker %s dispatch-lag p99 %dµs", r.RunID, w, v)
		}
	}
	return nil
}

// lagByWorkerJSON is the lag_p99_by_worker column: SQL NULL when there is
// no per-worker p99.
func lagByWorkerJSON(m map[string]int64) any {
	if len(m) == 0 {
		return nil
	}
	return m
}

// cpuByWorkerJSON is the cpu_p95_by_worker column: SQL NULL when there is
// no per-worker p95.
func cpuByWorkerJSON(m map[string]float64) any {
	if len(m) == 0 {
		return nil
	}
	return m
}
