//go:build integration

package store

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/loadforge/loadforge/internal/runstate"
)

func TestIntegrationClockOffsetColumns(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	tok := newRun(t, s, "clk", "w1", "w2")
	move(t, s, "clk", tok, runstate.Pending, runstate.Preparing)

	detail, _ := json.Marshal(map[string]any{"probes": 8, "answered": 8, "rtt_ns": 80_000})
	if err := s.RecordClockOffset(ctx, "clk", tok, "w1", &ClockOffset{OffsetNS: -1_250_000, ErrNS: 40_000}, detail); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordClockOffset(ctx, "clk", tok, "w2", nil, nil); err != nil {
		t.Fatal(err)
	}
	ws, err := s.RunWorkers(ctx, "clk")
	if err != nil || len(ws) != 2 {
		t.Fatalf("workers %+v, %v", ws, err)
	}
	if w := ws[0]; w.ClockOffsetNS == nil || *w.ClockOffsetNS != -1_250_000 || w.ClockOffsetErrNS == nil || *w.ClockOffsetErrNS != 40_000 {
		t.Errorf("w1: %+v", w)
	}
	if w := ws[1]; w.ClockOffsetNS != nil || w.ClockOffsetErrNS != nil {
		t.Errorf("w2: %+v, want unmeasured", w)
	}
	events, _ := s.Events(ctx, "clk")
	var logged int
	for _, e := range events {
		if e.Kind == EventClockOffset {
			logged++
		}
	}
	if logged != 2 {
		t.Errorf("%d clock_offset events, want 2", logged)
	}

	if err := s.RecordClockOffset(ctx, "clk", tok, "w1", &ClockOffset{ErrNS: -1}, nil); err == nil {
		t.Error("negative error bound stored")
	}
	if err := s.RecordClockOffset(ctx, "clk", tok, "w9", nil, nil); err == nil {
		t.Error("offset stored for a non-member")
	}

	// The schema itself: an offset and its error bound are set together.
	for name, set := range map[string]string{
		"offset without bound": `clock_offset_ns = 5, clock_offset_err_ns = NULL`,
		"bound without offset": `clock_offset_ns = NULL, clock_offset_err_ns = 5`,
		"negative bound":       `clock_offset_ns = 5, clock_offset_err_ns = -1`,
	} {
		if _, err := s.Pool().Exec(ctx, `UPDATE run_workers SET `+set+` WHERE run_id = 'clk' AND worker_id = 'w2'`); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
}
