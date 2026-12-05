//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/runstate"
)

func TestIntegrationRateRequests(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	if _, err := s.RequestRate(ctx, "no-such-run", 10); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown run: %v, want ErrNotFound", err)
	}
	tok := newRun(t, s, "rr")
	if _, err := s.RequestRate(ctx, "rr", 10); !errors.Is(err, ErrStateConflict) {
		t.Errorf("PENDING run: %v, want ErrStateConflict", err)
	}
	move(t, s, "rr", tok, runstate.Pending, runstate.Preparing, runstate.Ready, runstate.Running)
	if p, err := s.PendingRateRequest(ctx, "rr"); err != nil || p != nil {
		t.Fatalf("pending before any request: %+v %v", p, err)
	}
	id1, err := s.RequestRate(ctx, "rr", 150)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := s.RequestRate(ctx, "rr", 250)
	if err != nil {
		t.Fatal(err)
	}
	// Oldest first.
	p, err := s.PendingRateRequest(ctx, "rr")
	if err != nil || p == nil || p.ID != id1 || p.RatePerWorker != 150 {
		t.Fatalf("pending = %+v %v, want request %d at 150", p, err, id1)
	}
	eff := time.Date(2026, 12, 3, 12, 0, 2, 0, time.UTC)
	// A newer controller takes the run over: the old token is refused.
	newer, err := s.NextFenceToken(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.TakeRateRequest(ctx, "rr", newer, RateChange{RequestID: id1, RatePerWorker: 150, EffectiveAt: eff, CmdSeq: 3}); err != nil {
		t.Fatal(err)
	}
	if err := s.SkipRateRequest(ctx, "rr", tok, id2, "stale"); !errors.Is(err, ErrStaleFence) {
		t.Errorf("skip under the superseded token: %v, want ErrStaleFence", err)
	}
	tok = newer
	if err := s.TakeRateRequest(ctx, "rr", tok, RateChange{RequestID: id1, RatePerWorker: 150, EffectiveAt: eff, CmdSeq: 4}); !errors.Is(err, ErrStateConflict) {
		t.Errorf("taking a request twice: %v, want ErrStateConflict", err)
	}
	if p, _ := s.PendingRateRequest(ctx, "rr"); p == nil || p.ID != id2 {
		t.Fatalf("pending after taking the first = %+v, want %d", p, id2)
	}
	if err := s.SkipRateRequest(ctx, "rr", tok, id2, "too close to the end of the run"); err != nil {
		t.Fatal(err)
	}
	if p, _ := s.PendingRateRequest(ctx, "rr"); p != nil {
		t.Errorf("pending after skipping the second = %+v", p)
	}
	changes, err := s.RateChanges(ctx, "rr")
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].CmdSeq != 3 || changes[0].RatePerWorker != 150 || !changes[0].EffectiveAt.Equal(eff) || changes[0].RequestID != id1 {
		t.Errorf("rate changes = %+v", changes)
	}
	// The schema keeps a request either sent or skipped, never both.
	if _, err := s.Pool().Exec(ctx, `UPDATE run_rate_requests SET skipped_reason = 'x' WHERE id = $1`, id1); err == nil {
		t.Error("a sent request was also marked skipped")
	}
}

// The final target rate check: every member's final snapshot must report
// the last commanded rate, or the configured one if no RATE was sent.
func TestIntegrationTargetRateMismatches(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	tok := newRun(t, s, "tm") // configured at 100/s
	move(t, s, "tm", tok, runstate.Pending, runstate.Preparing, runstate.Ready, runstate.Running)
	final := func(w string, mrate int64) {
		r := aggSnapshot("tm", w, 0, true)
		r.TargetMRate = &mrate
		if _, err := s.InsertSnapshot(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	final("w1", 100_000)
	final("w2", 250_000)
	got, err := s.targetRateMismatches(ctx, "tm", 100)
	if err != nil || len(got) != 1 || got[0] != "w2" {
		t.Fatalf("no RATE sent: mismatches %v %v, want [w2]", got, err)
	}
	id, err := s.RequestRate(ctx, "tm", 250)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.TakeRateRequest(ctx, "tm", tok, RateChange{RequestID: id, RatePerWorker: 250, EffectiveAt: time.Now(), CmdSeq: 3}); err != nil {
		t.Fatal(err)
	}
	got, err = s.targetRateMismatches(ctx, "tm", 100)
	if err != nil || len(got) != 1 || got[0] != "w1" {
		t.Fatalf("RATE to 250 sent: mismatches %v %v, want [w1]", got, err)
	}
	in, _, err := s.VerdictInputs(ctx, "tm")
	if err != nil || len(in.TargetRateMismatches) != 1 || in.TargetRateMismatches[0] != "w1" {
		t.Errorf("verdict inputs mismatches = %v %v, want [w1]", in.TargetRateMismatches, err)
	}
}
