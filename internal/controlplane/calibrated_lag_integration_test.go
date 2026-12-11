//go:build integration

package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/engine"
	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/transport"
	"github.com/loadforge/loadforge/internal/worker"
)

// lateBy is an engine.Sleeper that releases every request d after its
// intended send time: a dispatcher with a steady extra lag of d.
func lateBy(d time.Duration) engine.Sleeper {
	return func(ctx context.Context, at time.Time) error { return engine.SleepUntil(ctx, at.Add(d)) }
}

// TestIntegrationCalibratedLagVerdict drives real runs (worker → Kafka →
// aggregator → controller) with two workers. w1 is calibrated with a
// profile whose jitter baseline p99 is 40µs and capacity-step p99 80µs, so
// its VALID bound is the 200µs floor, and its dispatcher releases every
// request 400µs late. w2 is uncalibrated and unslowed. w1's lag is within
// the default VALID bound (1ms) but not its own, so calibration makes the
// run's dispatch-lag signal DEGRADED; a per-run lag override replaces both
// workers' bounds.
//
// 400µs is a floor on w1's lag, not an estimate: every release is at least
// that late, so w1 exceeds its 200µs bound whatever this host adds. What
// the host adds on top is logged and folded into the verdict, as in the
// other end-to-end tests.
func TestIntegrationCalibratedLagVerdict(t *testing.T) {
	e := newEnv(t)
	const extra = 400 * time.Microsecond
	ids := e.addWorkers(2, func(c *worker.Config) {
		if strings.HasSuffix(c.ID, "-w1") {
			c.CapacityRPS = 1000
			c.Calibration = &transport.Calibration{HostClass: "it-host", MeasuredAt: time.Now().UTC(), PassPct: 20,
				Lag: &transport.LagCalibration{JitterP50US: 15, JitterP99US: 40, JitterP999US: 90, JitterMaxUS: 300, PassP99US: 80}}
			c.Sleeper = lateBy(extra)
		}
	})
	calibrated, uncalibrated := ids[0], ids[1]
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)

	for _, tc := range []struct {
		name       string
		thresholds json.RawMessage
		sources    map[string]string
		valid      map[string]int64
		// atLeast is the verdict w1's own lag forces on the signal; the
		// host can only make it worse.
		atLeast health.Verdict
	}{
		{
			name:    "calibrated",
			sources: map[string]string{calibrated: health.LagSourceCalibration, uncalibrated: health.LagSourceDefault},
			valid:   map[string]int64{calibrated: health.LagFloorUS, uncalibrated: 1000},
			atLeast: health.Degraded,
		},
		{
			name:       "override",
			thresholds: json.RawMessage(`{"lag_p99_valid_us": 5000, "lag_p99_degraded_us": 20000}`),
			sources:    map[string]string{calibrated: health.LagSourceOverride, uncalibrated: health.LagSourceOverride},
			valid:      map[string]int64{calibrated: 5000, uncalibrated: 5000},
			atLeast:    health.Valid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.waitIdle(c, ids)
			req := e.request(ids, func(r *RunRequest) {
				r.ID, r.DurationMS, r.Thresholds = e.prefix+"-callag-"+tc.name, 3000, tc.thresholds
			})
			var created struct{ ID, Error string }
			if code := doJSON(t, "POST", api.URL+"/runs", req, &created); code != http.StatusAccepted {
				t.Fatalf("POST /runs: %d %s", code, created.Error)
			}
			var v RunView
			until(t, 60*time.Second, "a verdict", func() bool {
				v = RunView{}
				doJSON(t, "GET", api.URL+"/runs/"+created.ID, nil, &v)
				return v.Verdict != ""
			})
			if v.State != string(runstate.Completed) {
				t.Fatalf("state %s, events %+v", v.State, v.Events)
			}
			var detail health.Result
			if err := json.Unmarshal(v.VerdictDetail, &detail); err != nil {
				t.Fatal(err)
			}
			sig := runSignal(t, detail, health.SignalLagP99)
			if sig.Unmeasured || sig.Value == nil {
				t.Fatalf("dispatch-lag signal unmeasured: %+v", sig)
			}
			t.Logf("dispatch-lag signal %s at %vµs (%s)", sig.Verdict, *sig.Value, sig.Detail)
			if health.Worst(sig.Verdict, tc.atLeast) != sig.Verdict {
				t.Errorf("dispatch-lag signal %s, want at least %s (%s)", sig.Verdict, tc.atLeast, sig.Detail)
			}
			if len(detail.LagBands) != 2 {
				t.Fatalf("lag_bands %+v, want one per worker", detail.LagBands)
			}
			for _, b := range detail.LagBands {
				if b.Source != tc.sources[b.WorkerID] || b.ValidUS != tc.valid[b.WorkerID] || b.P99US == nil {
					t.Errorf("band %+v, want source %s valid %dµs", b, tc.sources[b.WorkerID], tc.valid[b.WorkerID])
					continue
				}
				if b.WorkerID == calibrated && *b.P99US < extra.Microseconds() {
					t.Errorf("%s dispatch-lag p99 %dµs, below the %v every release was delayed by", b.WorkerID, *b.P99US, extra)
				}
				if b.WorkerID == calibrated && (b.JitterP99US == nil || *b.JitterP99US != 40 || b.PassP99US == nil || *b.PassP99US != 80) {
					t.Errorf("%s band lost its evidence: %+v", b.WorkerID, b)
				}
			}
			// w1 decides unless the host also pushed the unslowed w2 past
			// its own VALID bound, or the merged p99 was worse: then an
			// equal or worse verdict with a higher p99 decides instead,
			// which is correct.
			othersValid := true
			for _, b := range detail.LagBands {
				if b.WorkerID != calibrated && b.P99US != nil && *b.P99US > b.ValidUS {
					othersValid = false
				}
			}
			if strings.Contains(sig.Detail, "decided by the merged p99") {
				othersValid = false
			}
			if tc.atLeast == health.Degraded && sig.Verdict == health.Degraded && othersValid && !strings.Contains(sig.Detail, "decided by "+calibrated) {
				t.Errorf("detail %q, want decided by %s", sig.Detail, calibrated)
			}
			checkRunVerdict(t, v.Verdict, detail, health.Valid, health.SignalCPU, health.SignalClockSpread)
		})
	}
}
