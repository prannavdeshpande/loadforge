//go:build integration

package controlplane

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/worker"
)

// skewDials holds each worker's wall-clock skew, set between runs. A
// worker reads its skewed clock both when answering clock probes and when
// turning start_at into t0, so the skew really shifts its start.
type skewDials struct {
	mu   sync.Mutex
	skew map[string]time.Duration
}

func (d *skewDials) set(s map[string]time.Duration) {
	d.mu.Lock()
	d.skew = s
	d.mu.Unlock()
}

func (d *skewDials) clock(id string) func() time.Time {
	return func() time.Time {
		d.mu.Lock()
		s := d.skew[id]
		d.mu.Unlock()
		return time.Now().Add(s)
	}
}

// TestIntegrationClockSpreadVerdict drives real runs (controller → NATS
// clock probes → workers with skewed clocks → Postgres → verdict) and
// checks that each worker's measured offset brackets its injected skew and
// that the spread is banded with each estimate's error bound. The run sets
// its clock thresholds to 10ms / 50ms and the skews are tens of
// milliseconds, so the bands do not depend on NATS round trips on a loaded
// test machine; the defaults (1ms / 5ms) are unchanged.
func TestIntegrationClockSpreadVerdict(t *testing.T) {
	e := newEnv(t)
	dials := &skewDials{}
	ids := e.addWorkers(4, func(c *worker.Config) {
		c.Now = dials.clock(c.ID)
		c.NoClockProbes = strings.HasSuffix(c.ID, "-w4") // as a worker from before clock probes
	})
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)
	thresholds := json.RawMessage(`{"clock_spread_valid_ns": 10000000, "clock_spread_degraded_ns": 50000000}`)

	for _, tc := range []struct {
		name    string
		workers []string
		skews   []time.Duration // per worker in workers
		signal  health.Verdict  // the clock spread's band; "" = unmeasured
		verdict health.Verdict  // the run's: the dispatch window is still unmeasured
	}{
		{"aligned", ids[:3], []time.Duration{0, 2 * time.Millisecond, -time.Millisecond}, health.Valid, health.Degraded},
		{"drifting", ids[:3], []time.Duration{0, 25 * time.Millisecond, 0}, health.Degraded, health.Degraded},
		{"split", ids[:3], []time.Duration{0, 80 * time.Millisecond, 0}, health.Invalid, health.Invalid},
		{"unprobed", []string{ids[0], ids[3]}, []time.Duration{0, 0}, "", health.Degraded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.waitIdle(c, tc.workers)
			skew := map[string]time.Duration{}
			for i, w := range tc.workers {
				skew[w] = tc.skews[i]
			}
			dials.set(skew)
			req := e.request(tc.workers, func(r *RunRequest) {
				r.ID, r.DurationMS, r.Thresholds = e.prefix+"-clk-"+tc.name, 2000, thresholds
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
			// Clocks far apart make the verdict INVALID, not the run ABORTED.
			if v.State != string(runstate.Completed) {
				t.Fatalf("state %s, events %+v", v.State, v.Events)
			}

			for _, w := range v.Workers {
				if tc.signal == "" && strings.HasSuffix(w.WorkerID, "-w4") {
					if w.ClockOffsetNS != nil || w.ClockOffsetErrNS != nil {
						t.Errorf("%s answered no probe but has offset %v ± %v", w.WorkerID, w.ClockOffsetNS, w.ClockOffsetErrNS)
					}
					continue
				}
				if w.ClockOffsetNS == nil || w.ClockOffsetErrNS == nil {
					t.Errorf("%s: clock offset unmeasured", w.WorkerID)
					continue
				}
				o, eb, want := *w.ClockOffsetNS, *w.ClockOffsetErrNS, int64(skew[w.WorkerID])
				t.Logf("%s: offset %.3fms ± %.3fms, skew %v", w.WorkerID, float64(o)/1e6, float64(eb)/1e6, skew[w.WorkerID])
				if o-eb > want || o+eb < want {
					t.Errorf("%s: offset %dns ± %dns excludes the injected skew %dns", w.WorkerID, o, eb, want)
				}
			}

			var detail health.Result
			if err := json.Unmarshal(v.VerdictDetail, &detail); err != nil {
				t.Fatal(err)
			}
			var sig *health.Signal
			for i := range detail.Signals {
				if detail.Signals[i].Name == health.SignalClockSpread {
					sig = &detail.Signals[i]
				}
			}
			if sig == nil {
				t.Fatalf("no %s signal in %s", health.SignalClockSpread, v.VerdictDetail)
			}
			if measured := !slices.Contains(detail.Unmeasured, health.SignalClockSpread); tc.signal == "" && (measured || !sig.Unmeasured) {
				t.Errorf("clock spread measured without a probe answer: %+v", *sig)
			} else if tc.signal != "" && (!measured || sig.Verdict != tc.signal) {
				t.Errorf("clock spread %+v, want %s", *sig, tc.signal)
			}
			// The run verdict is the worst signal. Dispatch lag is judged too,
			// and every worker shares this -race test process on one host: a
			// loaded machine can make it INVALID on lag alone, which says
			// nothing about clocks. Anything else must match exactly.
			switch {
			case v.Verdict == string(tc.verdict):
			case v.Verdict == string(health.Invalid) && slices.Equal(detail.Invalid, []string{health.SignalLagP99}):
				t.Logf("run INVALID on dispatch lag alone (a loaded test machine), want %s otherwise", tc.verdict)
			default:
				t.Errorf("run verdict %s, want %s (detail %s)", v.Verdict, tc.verdict, v.VerdictDetail)
			}
			// INVALID numbers are diagnostics, never headline results (§5).
			if (v.Verdict == string(health.Invalid)) != (v.Results == nil && v.Diagnostics != nil) {
				t.Errorf("verdict %s: results %v, diagnostics %v", v.Verdict, v.Results != nil, v.Diagnostics != nil)
			}
		})
	}
}
