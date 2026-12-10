//go:build integration

package controlplane

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/transport"
	"github.com/loadforge/loadforge/internal/worker"
)

// TestIntegrationCalibratedCPUVerdict drives real runs (worker → Kafka →
// aggregator → controller) with two workers at the same injected 50% CPU:
// w1 is calibrated with a profile whose scheduler strained at 45%, w2 is
// uncalibrated. Without overrides each is judged on its own bounds, so w1
// is INVALID (bounds 45 / 45) while w2 is VALID (defaults 70 / 85), and w1
// decides the signal. A per-run CPU override replaces both workers' bounds.
func TestIntegrationCalibratedCPUVerdict(t *testing.T) {
	e := newEnv(t)
	strain := 45.0
	ids := e.addWorkers(2, func(c *worker.Config) {
		d := &dialCPU{} // one per worker: each tracks its own readings
		d.set(50)
		c.CPU = d.read
		if strings.HasSuffix(c.ID, "-w1") {
			c.CapacityRPS = 1000
			c.Calibration = &transport.Calibration{HostClass: "it-host", MeasuredAt: time.Now().UTC(), PassPct: 20, StrainPct: &strain}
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
		signal     health.Verdict
		sources    map[string]string
		valid      map[string]float64
		decidedBy  string
	}{
		{
			name:      "calibrated",
			signal:    health.Invalid,
			sources:   map[string]string{calibrated: health.CPUSourceCalibration, uncalibrated: health.CPUSourceDefault},
			valid:     map[string]float64{calibrated: 45, uncalibrated: 70},
			decidedBy: calibrated,
		},
		{
			name:       "override",
			thresholds: json.RawMessage(`{"cpu_valid": 60, "cpu_degraded": 80}`),
			signal:     health.Valid,
			sources:    map[string]string{calibrated: health.CPUSourceOverride, uncalibrated: health.CPUSourceOverride},
			valid:      map[string]float64{calibrated: 60, uncalibrated: 60},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.waitIdle(c, ids)
			req := e.request(ids, func(r *RunRequest) {
				r.ID, r.DurationMS, r.Thresholds = e.prefix+"-calcpu-"+tc.name, 3000, tc.thresholds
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
			sig := runSignal(t, detail, health.SignalCPU)
			if sig.Unmeasured || sig.Value == nil {
				t.Fatalf("CPU signal unmeasured: %+v", sig)
			}
			if math.Abs(*sig.Value-50) > 0.5 {
				t.Errorf("CPU p95 = %.2f%%, injected 50%%", *sig.Value)
			}
			if sig.Verdict != tc.signal {
				t.Errorf("CPU signal %s, want %s (%s)", sig.Verdict, tc.signal, sig.Detail)
			}
			if tc.decidedBy != "" && !strings.Contains(sig.Detail, "decided by "+tc.decidedBy) {
				t.Errorf("detail %q, want decided by %s", sig.Detail, tc.decidedBy)
			}
			if len(detail.CPUBands) != 2 {
				t.Fatalf("cpu_bands %+v, want one per worker", detail.CPUBands)
			}
			for _, b := range detail.CPUBands {
				if b.Source != tc.sources[b.WorkerID] || b.Valid != tc.valid[b.WorkerID] || b.P95 == nil {
					t.Errorf("band %+v, want source %s valid %v", b, tc.sources[b.WorkerID], tc.valid[b.WorkerID])
				}
			}
			checkRunVerdict(t, v.Verdict, detail, tc.signal, health.SignalClockSpread)
		})
	}
}
