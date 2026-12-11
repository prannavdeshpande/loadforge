//go:build integration

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/transport"
)

func readyAck(worker string, c *transport.Calibration) transport.Ack {
	capacity := 1000.0
	return transport.Ack{WorkerID: worker, CmdSeq: 1, Status: transport.StatusReady, CapacityRPS: &capacity, Calibration: c}
}

// A PREPARE ack's calibration evidence is stored with the worker and read
// back; an uncalibrated worker's reads as nil.
func TestIntegrationPrepareAckCalibration(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	tok := newRun(t, s, "calib-ack", "w1", "w2", "w3")
	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	strain := 48.25
	acks := []transport.Ack{
		readyAck("w1", &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: at, PassPct: 31.5, StrainPct: &strain}),
		readyAck("w2", &transport.Calibration{HostClass: "m7g", MeasuredAt: at, PassPct: 60}), // no strain seen
		readyAck("w3", nil),
	}
	for _, a := range acks {
		if err := s.RecordPrepareAck(ctx, "calib-ack", tok, a); err != nil {
			t.Fatal(err)
		}
	}
	ws, err := s.RunWorkers(ctx, "calib-ack")
	if err != nil || len(ws) != 3 {
		t.Fatalf("workers %+v, %v", ws, err)
	}
	if c := ws[0].Calibration; c == nil || c.HostClass != "c6i-2xl" || !c.MeasuredAt.Equal(at) || c.PassPct != 31.5 || c.StrainPct == nil || *c.StrainPct != strain {
		t.Errorf("w1 calibration %+v", c)
	}
	if c := ws[1].Calibration; c == nil || c.HostClass != "m7g" || c.StrainPct != nil {
		t.Errorf("w2 calibration %+v", c)
	}
	if ws[2].Calibration != nil {
		t.Errorf("w3 calibration %+v, want nil", ws[2].Calibration)
	}

	// The store refuses malformed evidence rather than storing it.
	newRun(t, s, "calib-bad", "w1")
	bad := readyAck("w1", &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: at, PassPct: -1})
	if err := s.RecordPrepareAck(ctx, "calib-bad", tok+1, bad); err == nil {
		t.Error("malformed calibration stored")
	}
}

// The schema keeps a worker's calibration whole: all of host class,
// measured_at and pass_pct, or none, and strain only with them.
func TestIntegrationWorkerCalibrationConstraints(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	newRun(t, s, "calib-schema", "w1")
	for name, set := range map[string]string{
		"host class only":     `calibration_host_class = 'c6i-2xl'`,
		"no pass_pct":         `calibration_host_class = 'c6i-2xl', calibration_measured_at = now()`,
		"strain only":         `calibration_strain_pct = 40`,
		"negative pass":       `calibration_host_class = 'c', calibration_measured_at = now(), calibration_pass_pct = -1`,
		"negative strain":     `calibration_host_class = 'c', calibration_measured_at = now(), calibration_pass_pct = 1, calibration_strain_pct = -1`,
		"malformed hostclass": `calibration_host_class = 'a.b', calibration_measured_at = now(), calibration_pass_pct = 1`,
	} {
		if _, err := s.Pool().Exec(ctx, `UPDATE run_workers SET `+set+` WHERE run_id = 'calib-schema'`); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE run_workers SET calibration_host_class = 'c', calibration_measured_at = now(),
			calibration_pass_pct = 20, calibration_strain_pct = 30 WHERE run_id = 'calib-schema'`); err != nil {
		t.Errorf("whole calibration refused: %v", err)
	}
}

// The result's per-worker CPU p95 is stored, read back, and must agree with
// the run's highest p95; a result written before migration 0008 reads nil.
func TestIntegrationResultCPUByWorker(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	h := aggSnapshot("", "", 0, false).Hists
	row := func(run string, p95 *float64, by map[string]float64) ResultRow {
		var samples int64
		if p95 != nil {
			samples = 10
		}
		return ResultRow{RunID: run, ExpectedSnapshots: 1, ReceivedSnapshots: 1, Counts: Counts{Intended: 10, OK: 10},
			Hists: h, CPUP95Pct: p95, CPUSamples: samples, CPUP95ByWorker: by, LagP99ByWorker: map[string]int64{"w1": 1}}
	}

	newRun(t, s, "cpu-by", "w1", "w2")
	if _, err := s.PutResult(ctx, row("cpu-by", ptr(61.25), map[string]float64{"w1": 61.25, "w2": 12.5})); err != nil {
		t.Fatal(err)
	}
	res, err := s.GetResult(ctx, "cpu-by")
	if err != nil || len(res.CPUP95ByWorker) != 2 || res.CPUP95ByWorker["w1"] != 61.25 || res.CPUP95ByWorker["w2"] != 12.5 {
		t.Fatalf("per-worker CPU p95 %v, %v", res.CPUP95ByWorker, err)
	}

	for i, c := range []struct {
		name string
		p95  *float64
		by   map[string]float64
	}{
		{"max disagrees", ptr(70.0), map[string]float64{"w1": 61.25}},
		{"per-worker without p95", nil, map[string]float64{"w1": 61.25}},
		{"p95 without per-worker", ptr(61.25), nil},
		{"negative", ptr(5.0), map[string]float64{"w1": 5, "w2": -1}},
		{"bad worker id", ptr(5.0), map[string]float64{"a.b": 5}},
	} {
		run := fmt.Sprintf("cpu-bad-%d", i)
		newRun(t, s, run, "w1", "w2")
		if ok, err := s.PutResult(ctx, row(run, c.p95, c.by)); err == nil || ok {
			t.Errorf("%s: stored", c.name)
		}
	}

	// A pre-0008 result: the run's highest p95 with no per-worker values.
	newRun(t, s, "cpu-old", "w1")
	if _, err := s.Pool().Exec(ctx, `INSERT INTO run_results (run_id, expected_snapshots, received_snapshots, rejected_snapshots,
			interval_ns_total, intended, ok, err, timeout, dropped, unfinished, clamped, latency_hist, lag_hist, send_delay_hist,
			p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us, cpu_p95_pct, cpu_samples)
		VALUES ('cpu-old', 1, 1, 0, 1, 10, 10, 0, 0, 0, 0, 0, 'l', 'g', 's', 1, 1, 1, 1, 1, 1, 40, 10)`); err != nil {
		t.Fatal(err)
	}
	if res, err := s.GetResult(ctx, "cpu-old"); err != nil || res.CPUP95ByWorker != nil || res.CPUP95Pct == nil {
		t.Errorf("pre-0008 result: per-worker %v, p95 %v, %v", res.CPUP95ByWorker, res.CPUP95Pct, err)
	}
	// The schema refuses per-worker values without the run's p95.
	if _, err := s.Pool().Exec(ctx, `UPDATE run_results SET cpu_p95_pct = NULL, cpu_p95_by_worker = '{"w1": 1}' WHERE run_id = 'cpu-old'`); err == nil {
		t.Error("schema accepted per-worker CPU p95 without cpu_p95_pct")
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE run_results SET cpu_p95_by_worker = '[1]' WHERE run_id = 'cpu-old'`); err == nil {
		t.Error("schema accepted a non-object cpu_p95_by_worker")
	}
}

// VerdictInputs joins each member's calibration to its own CPU p95, and the
// verdict judges each worker on its own bounds: a calibrated worker over its
// strain point makes the run INVALID although a busier uncalibrated one is
// VALID. A per-run CPU override replaces every worker's bounds.
func TestIntegrationVerdictInputsCalibratedCPU(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	h := aggSnapshot("", "", 0, false).Hists
	strain := 45.0
	setup := func(run string, thresholds string) {
		t.Helper()
		tok := newRun(t, s, run, "w1", "w2") //nolint:contextcheck // test helper with its own context, like every other newRun call
		if thresholds != "" {
			if _, err := s.Pool().Exec(ctx, `UPDATE runs SET thresholds = $2 WHERE id = $1`, run, thresholds); err != nil {
				t.Fatal(err)
			}
		}
		for _, a := range []transport.Ack{
			readyAck("w1", nil),
			readyAck("w2", &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: time.Now(), PassPct: 30, StrainPct: &strain}),
		} {
			if err := s.RecordPrepareAck(ctx, run, tok, a); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.PutResult(ctx, ResultRow{RunID: run, ExpectedSnapshots: 1, ReceivedSnapshots: 1,
			Counts: Counts{Intended: 10, OK: 10}, Hists: h, CPUP95Pct: ptr(65.0), CPUSamples: 20,
			CPUP95ByWorker: map[string]float64{"w1": 65, "w2": 48}, LagP99ByWorker: map[string]int64{"w1": 1, "w2": 1}}); err != nil {
			t.Fatal(err)
		}
	}
	cpuOf := func(run string) (health.Inputs, health.Result) {
		t.Helper()
		in, th, err := s.VerdictInputs(ctx, run)
		if err != nil {
			t.Fatal(err)
		}
		r, err := health.Evaluate(in, th)
		if err != nil {
			t.Fatal(err)
		}
		return in, r
	}

	setup("cpu-calib", "")
	in, r := cpuOf("cpu-calib")
	if !in.CPUPerWorker || in.CPUOverride || len(in.CPUMembers) != 2 || in.CPUMembers[1].Calibration == nil ||
		in.CPUMembers[1].P95 == nil || *in.CPUMembers[1].P95 != 48 {
		t.Fatalf("inputs %+v", in)
	}
	if !slices.Contains(r.Invalid, health.SignalCPU) {
		t.Errorf("calibrated worker over its strain point: invalid %v, degraded %v", r.Invalid, r.Degraded)
	}
	sources := map[string]string{}
	for _, b := range r.CPUBands {
		sources[b.WorkerID] = b.Source
	}
	if sources["w1"] != health.CPUSourceDefault || sources["w2"] != health.CPUSourceCalibration {
		t.Errorf("bands %+v", r.CPUBands)
	}

	setup("cpu-override", `{"cpu_valid": 66, "cpu_degraded": 80}`)
	in, r = cpuOf("cpu-override")
	if !in.CPUOverride || slices.Contains(r.Invalid, health.SignalCPU) || slices.Contains(r.Degraded, health.SignalCPU) {
		t.Errorf("override: CPU invalid %v degraded %v, want VALID under 66%%", r.Invalid, r.Degraded)
	}
	for _, b := range r.CPUBands {
		if b.Source != health.CPUSourceOverride || b.Valid != 66 || b.Degraded != 80 {
			t.Errorf("override band %+v", b)
		}
	}
}
