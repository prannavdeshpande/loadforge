//go:build integration

package store

import (
	"context"
	"slices"
	"testing"

	"github.com/loadforge/loadforge/internal/health"
)

// rawSnapshot inserts a snapshot row directly, bypassing InsertSnapshot's
// checks, so the schema's own constraints are what is tested. nil CPU
// values are stored as NULL, as on a row written before migration 0004.
func rawSnapshot(s *Store, run string, seq int64, cpuNS, windowNS, procs *int64) error {
	_, err := s.Pool().Exec(context.Background(), `INSERT INTO run_snapshots (run_id, worker_id, seq,
			interval_start_ns, interval_end_ns, interval_ns, intended, ok, err, timeout, dropped, unfinished, clamped,
			latency_hist, lag_hist, send_delay_hist, final, cpu_ns, cpu_window_ns, gomaxprocs)
		VALUES ($1, 'w1', $2, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 'l', 'g', 's', false, $3, $4, $5)`,
		run, seq, cpuNS, windowNS, procs)
	return err
}

func TestIntegrationWorkerCPUColumns(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	newRun(t, s, "cpu", "w1")

	want := aggSnapshot("cpu", "w1", 0, false)
	want.CPU = CPU{NS: 2_800_000_000, WindowNS: 1_000_000_417, GOMAXPROCS: 4}
	mustInsert(t, s, want)
	got, err := s.GetSnapshot(ctx, "cpu", "w1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got.CPU != want.CPU {
		t.Errorf("CPU = %+v, want %+v", got.CPU, want.CPU)
	}

	// A row from before migration 0004 has NULL CPU columns: no reading.
	if err := rawSnapshot(s, "cpu", 1, nil, nil, nil); err != nil {
		t.Fatalf("version 2 row: %v", err)
	}
	if got, err := s.GetSnapshot(ctx, "cpu", "w1", 1); err != nil || got.CPU != (CPU{}) {
		t.Errorf("version 2 row reads as %+v, %v; want no reading", got.CPU, err)
	}

	for name, c := range map[string][3]*int64{
		"cpu without window":  {ptr[int64](5), ptr[int64](0), ptr[int64](2)},
		"negative cpu":        {ptr[int64](-1), ptr[int64](10), ptr[int64](2)},
		"zero gomaxprocs":     {ptr[int64](5), ptr[int64](10), ptr[int64](0)},
		"partly NULL":         {ptr[int64](5), nil, ptr[int64](2)},
		"gomaxprocs only set": {nil, nil, ptr[int64](2)},
	} {
		if err := rawSnapshot(s, "cpu", 9, c[0], c[1], c[2]); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
}

// The result's CPU p95 reaches the verdict: measured, judged against the
// thresholds, and absent from the unmeasured list.
func TestIntegrationVerdictInputsCPU(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	h := aggSnapshot("", "", 0, false).Hists

	newRun(t, s, "cpu-hot", "w1")
	p95 := 72.5
	if _, err := s.PutResult(ctx, ResultRow{RunID: "cpu-hot", ExpectedSnapshots: 1, ReceivedSnapshots: 1,
		Counts: Counts{Intended: 10, OK: 10}, Hists: h, CPUP95Pct: &p95, CPUSamples: 30,
		CPUP95ByWorker: map[string]float64{"w1": p95}, LagP99ByWorker: map[string]int64{"w1": 1}}); err != nil {
		t.Fatal(err)
	}
	res, err := s.GetResult(ctx, "cpu-hot")
	if err != nil || res.CPUP95Pct == nil || *res.CPUP95Pct != p95 || res.CPUSamples != 30 {
		t.Fatalf("result CPU = %v from %d samples, %v", res.CPUP95Pct, res.CPUSamples, err)
	}
	in, th, err := s.VerdictInputs(ctx, "cpu-hot")
	if err != nil || in.CPUP95Percent == nil || *in.CPUP95Percent != p95 {
		t.Fatalf("inputs CPU = %v, %v", in.CPUP95Percent, err)
	}
	r, err := health.Evaluate(in, th)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(r.Unmeasured, health.SignalCPU) || !slices.Contains(r.Degraded, health.SignalCPU) {
		t.Errorf("72.5%% CPU: degraded %v, unmeasured %v; want CPU degraded and measured", r.Degraded, r.Unmeasured)
	}

	newRun(t, s, "cpu-none", "w1")
	if _, err := s.PutResult(ctx, ResultRow{RunID: "cpu-none", ExpectedSnapshots: 1, ReceivedSnapshots: 1,
		Counts: Counts{Intended: 10, OK: 10}, Hists: h, LagP99ByWorker: map[string]int64{"w1": 1}}); err != nil {
		t.Fatal(err)
	}
	if in, _, err := s.VerdictInputs(ctx, "cpu-none"); err != nil || in.CPUP95Percent != nil {
		t.Errorf("no p95 stored: inputs CPU = %v, %v; want unmeasured", in.CPUP95Percent, err)
	}
}
