//go:build integration

package controlplane

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/procstat"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/worker"
)

// dialCPU is a procstat.Source whose CPU percent can be turned between
// runs. Each reading adds percent × GOMAXPROCS × the time since the
// previous one, so every snapshot window reads exactly percent: the worker
// reports runtime.GOMAXPROCS(0) with each reading.
type dialCPU struct {
	mu      sync.Mutex
	percent float64
	last    procstat.Reading
}

func (d *dialCPU) set(p float64) {
	d.mu.Lock()
	d.percent = p
	d.mu.Unlock()
}

func (d *dialCPU) read() (procstat.Reading, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	if !d.last.At.IsZero() {
		d.last.CPU += time.Duration(d.percent / 100 * float64(runtime.GOMAXPROCS(0)) * float64(now.Sub(d.last.At)))
	}
	d.last.At = now
	return d.last, nil
}

// TestIntegrationWorkerCPUVerdict drives real runs (worker → Kafka →
// aggregator → controller) with an injected CPU source, and checks the
// stored verdict judges worker CPU p95 against the default thresholds
// (VALID ≤ 70%, DEGRADED ≤ 85%, else INVALID) instead of calling it
// unmeasured.
func TestIntegrationWorkerCPUVerdict(t *testing.T) {
	e := newEnv(t)
	cpu := &dialCPU{}
	ids := e.addWorkers(1, func(c *worker.Config) { c.CPU = cpu.read })
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)

	for _, tc := range []struct {
		name    string
		percent float64
		signal  health.Verdict // the CPU signal's band
		verdict health.Verdict // the run's: rate and clock offset are still unmeasured
	}{
		{"healthy", 30, health.Valid, health.Degraded},
		{"strained", 80, health.Degraded, health.Degraded},
		{"overloaded", 95, health.Invalid, health.Invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The verdict can be stored before the worker's next heartbeat
			// says it is idle, and the controller rightly refuses a busy one.
			until(t, 10*time.Second, "workers idle", func() bool {
				for _, id := range ids {
					if at, runID, ok := c.reg.Last(id); !ok || runID != "" || time.Since(at) > 2*time.Second {
						return false
					}
				}
				return true
			})
			cpu.set(tc.percent)
			req := e.request(ids, func(r *RunRequest) { r.ID = e.prefix + "-cpu-" + tc.name; r.DurationMS = 3000 })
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
			// An overloaded generator still completes: the verdict, not an
			// abort, is what marks its numbers untrustworthy.
			if v.State != string(runstate.Completed) {
				t.Fatalf("state %s, events %+v", v.State, v.Events)
			}
			var detail health.Result
			if err := json.Unmarshal(v.VerdictDetail, &detail); err != nil {
				t.Fatal(err)
			}
			var sig *health.Signal
			for i := range detail.Signals {
				if detail.Signals[i].Name == health.SignalCPU {
					sig = &detail.Signals[i]
				}
			}
			if sig == nil {
				t.Fatalf("no %s signal in %s", health.SignalCPU, v.VerdictDetail)
			}
			if sig.Unmeasured || slices.Contains(detail.Unmeasured, health.SignalCPU) || sig.Value == nil {
				t.Fatalf("CPU signal unmeasured: %+v", *sig)
			}
			if math.Abs(*sig.Value-tc.percent) > 0.5 {
				t.Errorf("CPU p95 = %.2f%%, injected %v%%", *sig.Value, tc.percent)
			}
			if sig.Verdict != tc.signal || v.Verdict != string(tc.verdict) {
				t.Errorf("CPU signal %s, run verdict %s; want %s, %s", sig.Verdict, v.Verdict, tc.signal, tc.verdict)
			}
			// INVALID numbers are diagnostics, never headline results (§5).
			if (tc.verdict == health.Invalid) != (v.Results == nil && v.Diagnostics != nil) {
				t.Errorf("verdict %s: results %v, diagnostics %v", v.Verdict, v.Results != nil, v.Diagnostics != nil)
			}
			res, err := e.st.GetResult(context.Background(), created.ID)
			if err != nil || res.CPUSamples == 0 {
				t.Errorf("run_results CPU samples = %d, %v", res.CPUSamples, err)
			}
		})
	}
}
