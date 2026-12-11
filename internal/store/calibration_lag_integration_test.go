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

func lagEvidence(jitterP99, passP99 int64) *transport.LagCalibration {
	return &transport.LagCalibration{JitterP50US: jitterP99 / 2, JitterP99US: jitterP99, JitterP999US: jitterP99 * 2,
		JitterMaxUS: jitterP99 * 4, PassP99US: passP99}
}

// A PREPARE ack's dispatch-lag evidence is stored with the worker and read
// back; an ack whose calibration carries none reads back with Lag nil.
func TestIntegrationPrepareAckLagCalibration(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	tok := newRun(t, s, "lag-ack", "w1", "w2", "w3")
	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	for _, a := range []transport.Ack{
		readyAck("w1", &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: at, PassPct: 31.5, Lag: lagEvidence(80, 240)}),
		readyAck("w2", &transport.Calibration{HostClass: "m7g", MeasuredAt: at, PassPct: 60}), // from before lag evidence
		readyAck("w3", nil),
	} {
		if err := s.RecordPrepareAck(ctx, "lag-ack", tok, a); err != nil {
			t.Fatal(err)
		}
	}
	ws, err := s.RunWorkers(ctx, "lag-ack")
	if err != nil || len(ws) != 3 {
		t.Fatalf("workers %+v, %v", ws, err)
	}
	if c := ws[0].Calibration; c == nil || c.Lag == nil || *c.Lag != *lagEvidence(80, 240) {
		t.Errorf("w1 calibration %+v", c)
	}
	if c := ws[1].Calibration; c == nil || c.Lag != nil {
		t.Errorf("w2 calibration %+v, want CPU evidence only", c)
	}
	if ws[2].Calibration != nil {
		t.Errorf("w3 calibration %+v, want nil", ws[2].Calibration)
	}

	newRun(t, s, "lag-bad", "w1")
	bad := readyAck("w1", &transport.Calibration{HostClass: "c", MeasuredAt: at, PassPct: 10,
		Lag: &transport.LagCalibration{JitterP50US: 9, JitterP99US: 1, JitterP999US: 2, JitterMaxUS: 3}})
	if err := s.RecordPrepareAck(ctx, "lag-bad", tok+1, bad); err == nil {
		t.Error("malformed lag evidence stored")
	}
}

// The schema keeps lag evidence whole, ordered, within the histogram's
// range and only with a profile identity.
func TestIntegrationWorkerLagCalibrationConstraints(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	newRun(t, s, "lag-schema", "w1")
	profile := `calibration_host_class = 'c', calibration_measured_at = now(), calibration_pass_pct = 20`
	whole := `calibration_jitter_p50_us = 10, calibration_jitter_p99_us = 20, calibration_jitter_p999_us = 30,
		calibration_jitter_max_us = 40, calibration_pass_lag_p99_us = 50`
	for name, set := range map[string]string{
		"without a profile": whole,
		"jitter p99 only":   profile + `, calibration_jitter_p99_us = 20`,
		"no pass lag": profile + `, calibration_jitter_p50_us = 10, calibration_jitter_p99_us = 20,
			calibration_jitter_p999_us = 30, calibration_jitter_max_us = 40`,
		"unordered":   profile + `, ` + whole + `, calibration_jitter_p50_us = 25`,
		"negative":    profile + `, ` + whole + `, calibration_pass_lag_p99_us = -1`,
		"beyond 60 s": profile + `, ` + whole + `, calibration_pass_lag_p99_us = 60000001`,
	} {
		if _, err := s.Pool().Exec(ctx, `UPDATE run_workers SET `+set+` WHERE run_id = 'lag-schema'`); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE run_workers SET `+profile+`, `+whole+` WHERE run_id = 'lag-schema'`); err != nil {
		t.Errorf("whole lag evidence refused: %v", err)
	}
}

// The result's per-worker dispatch-lag p99 is stored and read back, present
// exactly when requests were released; it is not compared with the merged
// p99, which may exceed every worker's. A pre-0009 result reads nil.
func TestIntegrationResultLagByWorker(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	h := aggSnapshot("", "", 0, false).Hists
	row := func(run string, intended int64, merged int64, by map[string]int64) ResultRow {
		return ResultRow{RunID: run, ExpectedSnapshots: 1, ReceivedSnapshots: 1, Counts: Counts{Intended: intended, OK: intended},
			Hists: h, Percentiles: Percentiles{LagP99: merged}, LagP99ByWorker: by}
	}

	newRun(t, s, "lag-by", "w1", "w2")
	// The merged p99 above both workers' is legitimate (design.md §5).
	if _, err := s.PutResult(ctx, row("lag-by", 10, 3001, map[string]int64{"w1": 5, "w2": 7})); err != nil {
		t.Fatal(err)
	}
	res, err := s.GetResult(ctx, "lag-by")
	if err != nil || len(res.LagP99ByWorker) != 2 || res.LagP99ByWorker["w1"] != 5 || res.LagP99ByWorker["w2"] != 7 || res.LagP99 != 3001 {
		t.Fatalf("per-worker lag p99 %v merged %d, %v", res.LagP99ByWorker, res.LagP99, err)
	}
	newRun(t, s, "lag-none", "w1")
	if _, err := s.PutResult(ctx, row("lag-none", 0, 0, nil)); err != nil {
		t.Errorf("nothing released, no per-worker lag: %v", err)
	}

	for i, c := range []struct {
		name     string
		intended int64
		by       map[string]int64
	}{
		{"released without per-worker", 10, nil},
		{"per-worker without a release", 0, map[string]int64{"w1": 5}},
		{"negative", 10, map[string]int64{"w1": -1}},
		{"beyond 60 s", 10, map[string]int64{"w1": transport.MaxLagUS + 1}},
		{"bad worker id", 10, map[string]int64{"a.b": 5}},
	} {
		run := fmt.Sprintf("lag-bad-%d", i)
		newRun(t, s, run, "w1")
		if ok, err := s.PutResult(ctx, row(run, c.intended, 5, c.by)); err == nil || ok {
			t.Errorf("%s: stored", c.name)
		}
	}

	// A pre-0009 result: only the merged p99.
	newRun(t, s, "lag-old", "w1")
	if _, err := s.Pool().Exec(ctx, `INSERT INTO run_results (run_id, expected_snapshots, received_snapshots, rejected_snapshots,
			interval_ns_total, intended, ok, err, timeout, dropped, unfinished, clamped, latency_hist, lag_hist, send_delay_hist,
			p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us)
		VALUES ('lag-old', 1, 1, 0, 1, 10, 10, 0, 0, 0, 0, 0, 'l', 'g', 's', 1, 1, 1, 1, 1, 400)`); err != nil {
		t.Fatal(err)
	}
	if res, err := s.GetResult(ctx, "lag-old"); err != nil || res.LagP99ByWorker != nil || res.LagP99 != 400 {
		t.Errorf("pre-0009 result: per-worker %v, merged %d, %v", res.LagP99ByWorker, res.LagP99, err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE run_results SET lag_p99_by_worker = '[1]' WHERE run_id = 'lag-old'`); err == nil {
		t.Error("schema accepted a non-object lag_p99_by_worker")
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE run_results SET intended = 0, ok = 0, lag_p99_by_worker = '{"w1": 1}' WHERE run_id = 'lag-old'`); err == nil {
		t.Error("schema accepted per-worker lag p99 without a released request")
	}
}

// VerdictInputs joins each member's lag evidence to its own p99, and the
// verdict judges each worker on its own bounds: a calibrated worker above
// 2 × its normal lag is DEGRADED although a slower uncalibrated one is
// VALID. A per-run lag override replaces every worker's bounds; a pre-0009
// result with a calibrated member is unmeasured.
func TestIntegrationVerdictInputsCalibratedLag(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	h := aggSnapshot("", "", 0, false).Hists
	setup := func(run, thresholds string, by map[string]int64) {
		t.Helper()
		tok := newRun(t, s, run, "w1", "w2") //nolint:contextcheck // test helper with its own context, like every other newRun call
		if thresholds != "" {
			if _, err := s.Pool().Exec(ctx, `UPDATE runs SET thresholds = $2 WHERE id = $1`, run, thresholds); err != nil {
				t.Fatal(err)
			}
		}
		for _, a := range []transport.Ack{
			readyAck("w1", nil),
			readyAck("w2", &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: time.Now(), PassPct: 30, Lag: lagEvidence(60, 150)}),
		} {
			if err := s.RecordPrepareAck(ctx, run, tok, a); err != nil {
				t.Fatal(err)
			}
		}
		if by == nil {
			// Written as a pre-0009 aggregator would: no per-worker values.
			if _, err := s.Pool().Exec(ctx, `INSERT INTO run_results (run_id, expected_snapshots, received_snapshots, rejected_snapshots,
					interval_ns_total, intended, ok, err, timeout, dropped, unfinished, clamped, latency_hist, lag_hist, send_delay_hist,
					p50_us, p90_us, p99_us, p999_us, max_us, lag_p99_us)
				VALUES ($1, 1, 1, 0, 1, 10, 10, 0, 0, 0, 0, 0, $2, $3, $4, 1, 1, 1, 1, 1, 400)`, run, h.Latency, h.Lag, h.SendDelay); err != nil {
				t.Fatal(err)
			}
			return
		}
		if _, err := s.PutResult(ctx, ResultRow{RunID: run, ExpectedSnapshots: 1, ReceivedSnapshots: 1,
			Counts: Counts{Intended: 10, OK: 10}, Hists: h, Percentiles: Percentiles{LagP99: 600}, LagP99ByWorker: by}); err != nil {
			t.Fatal(err)
		}
	}
	lagOf := func(run string) (health.Inputs, health.Result) {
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
	bands := func(r health.Result) map[string]health.LagBand {
		out := map[string]health.LagBand{}
		for _, b := range r.LagBands {
			out[b.WorkerID] = b
		}
		return out
	}

	// w2 is calibrated at VALID ≤ 2 × 150 = 300µs; w1 is on the defaults.
	setup("lag-calib", "", map[string]int64{"w1": 800, "w2": 450})
	in, r := lagOf("lag-calib")
	if !in.LagPerWorker || in.LagOverride || len(in.LagMembers) != 2 || in.LagMembers[1].Calibration == nil ||
		in.LagMembers[1].P99US == nil || *in.LagMembers[1].P99US != 450 {
		t.Fatalf("inputs %+v", in)
	}
	if !slices.Contains(r.Degraded, health.SignalLagP99) {
		t.Errorf("calibrated worker above its bound: degraded %v, invalid %v", r.Degraded, r.Invalid)
	}
	b := bands(r)
	if b["w1"].Source != health.LagSourceDefault || b["w1"].ValidUS != 1000 ||
		b["w2"].Source != health.LagSourceCalibration || b["w2"].ValidUS != 300 || b["w2"].DegradedUS != 10_000 {
		t.Errorf("bands %+v", r.LagBands)
	}

	setup("lag-override", `{"lag_p99_valid_us": 900}`, map[string]int64{"w1": 800, "w2": 450})
	in, r = lagOf("lag-override")
	if !in.LagOverride || slices.Contains(r.Degraded, health.SignalLagP99) || slices.Contains(r.Invalid, health.SignalLagP99) {
		t.Errorf("override: lag degraded %v invalid %v, want VALID under 900µs", r.Degraded, r.Invalid)
	}
	for _, b := range r.LagBands {
		if b.Source != health.LagSourceOverride || b.ValidUS != 900 {
			t.Errorf("override band %+v", b)
		}
	}

	setup("lag-old-calib", "", nil)
	in, r = lagOf("lag-old-calib")
	if in.LagPerWorker || !slices.Contains(r.Unmeasured, health.SignalLagP99) {
		t.Errorf("pre-0009 result with a calibrated member: per-worker %v, unmeasured %v", in.LagPerWorker, r.Unmeasured)
	}
}
