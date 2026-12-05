package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/loadforge/loadforge/internal/engine"
)

// Event kinds for mid-run rate changes (design.md §6.1, §8.1).
const (
	// EventRateChange records a RATE the driver is about to send: its
	// cmd_seq, the new per-worker rate and effective_at. The last one is the
	// run's commanded rate, which every worker's final snapshot must report.
	EventRateChange = "rate_change"
	// EventRateSkipped records a rate request the driver did not send,
	// with the reason.
	EventRateSkipped = "rate_skipped"
)

// RateRequest is a pending request to change a running run's per-worker
// rate (POST /runs/{id}/rate).
type RateRequest struct {
	ID            int64
	RunID         string
	RatePerWorker float64
	RequestedAt   time.Time
}

// RateChange is a RATE the driver sent, as recorded in its rate_change
// event.
type RateChange struct {
	RequestID     int64     `json:"request_id"`
	RatePerWorker float64   `json:"rate_per_worker"`
	EffectiveAt   time.Time `json:"effective_at"`
	CmdSeq        uint64    `json:"-"`
}

// RequestRate records a request to change a RUNNING run's per-worker rate
// and returns its ID. Like RequestStop it is deliberately not fenced: any
// controller instance may take the request, and the run's driver acts on
// it (design.md §8.5). It fails with ErrNotFound for an unknown run and
// ErrStateConflict for one that is not RUNNING.
func (s *Store) RequestRate(ctx context.Context, runID string, rate float64) (int64, error) {
	if !(rate > 0) || math.IsInf(rate, 0) {
		return 0, fmt.Errorf("store: rate %v must be a positive finite number", rate)
	}
	var id int64
	err := s.pool.QueryRow(ctx, `INSERT INTO run_rate_requests (run_id, rate_per_worker)
		SELECT id, $2 FROM runs WHERE id = $1 AND state = 'RUNNING'
		RETURNING id`, runID, rate).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("store: request rate %s: %w", runID, err)
	}
	run, err := s.GetRun(ctx, runID)
	if err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("%w: run %s is %s, not RUNNING", ErrStateConflict, runID, run.State)
}

// PendingRateRequest returns the run's oldest rate request not yet taken,
// or nil if there is none.
func (s *Store) PendingRateRequest(ctx context.Context, runID string) (*RateRequest, error) {
	r := RateRequest{RunID: runID}
	err := s.pool.QueryRow(ctx, `SELECT id, rate_per_worker, requested_at FROM run_rate_requests
		WHERE run_id = $1 AND taken_at IS NULL ORDER BY id LIMIT 1`, runID).Scan(&r.ID, &r.RatePerWorker, &r.RequestedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: pending rate request %s: %w", runID, err)
	}
	return &r, nil
}

// TakeRateRequest marks a pending request as sent under the caller's
// fencing token and logs the RATE it becomes as a rate_change event. The
// driver calls it after logging the command's cmd_seq and before sending
// it, so a later controller always sees what was commanded.
func (s *Store) TakeRateRequest(ctx context.Context, runID string, fenceToken uint64, rc RateChange) error {
	if rc.CmdSeq == 0 || rc.EffectiveAt.IsZero() || !(rc.RatePerWorker > 0) {
		return fmt.Errorf("store: rate change %+v is incomplete", rc)
	}
	return s.guarded(ctx, runID, fenceToken, func(tx pgx.Tx, _ string) error {
		if err := takeRequest(ctx, tx, runID, rc.RequestID, `cmd_seq = $3`, rc.CmdSeq); err != nil {
			return err
		}
		detail, err := json.Marshal(rc)
		if err != nil {
			return err
		}
		return appendEvent(ctx, tx, runID, fenceToken, Event{Kind: EventRateChange, CmdSeq: rc.CmdSeq, Detail: detail}, "", "")
	})
}

// SkipRateRequest marks a pending request as not sent, with the reason,
// and logs a rate_skipped event.
func (s *Store) SkipRateRequest(ctx context.Context, runID string, fenceToken uint64, requestID int64, reason string) error {
	if reason == "" {
		return errors.New("store: skipping a rate request needs a reason")
	}
	return s.guarded(ctx, runID, fenceToken, func(tx pgx.Tx, _ string) error {
		if err := takeRequest(ctx, tx, runID, requestID, `skipped_reason = $3`, reason); err != nil {
			return err
		}
		detail, err := json.Marshal(map[string]any{"request_id": requestID, "reason": reason})
		if err != nil {
			return err
		}
		return appendEvent(ctx, tx, runID, fenceToken, Event{Kind: EventRateSkipped, Detail: detail}, "", "")
	})
}

func takeRequest(ctx context.Context, tx pgx.Tx, runID string, id int64, set string, arg any) error {
	tag, err := tx.Exec(ctx, `UPDATE run_rate_requests SET taken_at = now(), `+set+`
		WHERE id = $1 AND run_id = $2 AND taken_at IS NULL`, id, runID, arg)
	if err != nil {
		return fmt.Errorf("store: take rate request %d: %w", id, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: rate request %d of run %s is not pending", ErrStateConflict, id, runID)
	}
	return nil
}

// RateChanges lists the RATEs sent for a run, oldest first.
func (s *Store) RateChanges(ctx context.Context, runID string) ([]RateChange, error) {
	rows, err := s.pool.Query(ctx, `SELECT cmd_seq, detail FROM run_events
		WHERE run_id = $1 AND kind = $2 ORDER BY id`, runID, EventRateChange)
	if err != nil {
		return nil, fmt.Errorf("store: rate changes %s: %w", runID, err)
	}
	defer rows.Close()
	var out []RateChange
	for rows.Next() {
		var (
			rc     RateChange
			detail []byte
		)
		if err := rows.Scan(&rc.CmdSeq, &detail); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(detail, &rc); err != nil {
			return nil, fmt.Errorf("store: rate change of run %s: %w", runID, err)
		}
		out = append(out, rc)
	}
	return out, rows.Err()
}

// targetRateMismatches lists the members whose stored final snapshot
// reports a schedule rate other than the run's commanded one: the last
// RATE sent, or the configured rate if none was (design.md §5). Snapshots
// from before version 5 report no rate and are not compared.
func (s *Store) targetRateMismatches(ctx context.Context, runID string, configured float64) ([]string, error) {
	commanded := configured
	changes, err := s.RateChanges(ctx, runID)
	if err != nil {
		return nil, err
	}
	if n := len(changes); n > 0 {
		commanded = changes[n-1].RatePerWorker
	}
	want, err := engine.MilliRate(commanded)
	if err != nil {
		return nil, fmt.Errorf("store: run %s commanded rate: %w", runID, err)
	}
	rows, err := s.pool.Query(ctx, `SELECT worker_id, target_mrate FROM run_snapshots
		WHERE run_id = $1 AND final AND target_mrate IS NOT NULL`, runID)
	if err != nil {
		return nil, fmt.Errorf("store: final target rates %s: %w", runID, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var (
			w string
			m int64
		)
		if err := rows.Scan(&w, &m); err != nil {
			return nil, err
		}
		if m != want {
			out = append(out, w)
		}
	}
	sort.Strings(out)
	return out, rows.Err()
}
