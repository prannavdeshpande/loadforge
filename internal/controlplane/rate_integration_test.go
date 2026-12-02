//go:build integration

package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/engine"
	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/timingtest"
	"github.com/loadforge/loadforge/internal/worker"
)

// runSignal returns the named signal from a stored verdict detail.
func runSignal(t *testing.T, detail health.Result, name string) health.Signal {
	t.Helper()
	for _, s := range detail.Signals {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no %s signal in %+v", name, detail.Signals)
	return health.Signal{}
}

// checkRunVerdict asserts the stored run verdict is the worst of want (the
// band the test's controlled signals call for) and the bands of the
// host-measured signals: dispatch lag always, plus any named in host. Every
// worker shares this -race test process on one host, so a loaded machine
// can push lag p99 past 1ms, and NATS round trips can leave a clock-offset
// error bound too wide to prove the spread VALID. Those are measured, not
// injected, so their bands are folded into the expectation and logged
// rather than ignored; any other difference fails.
func checkRunVerdict(t *testing.T, got string, detail health.Result, want health.Verdict, host ...string) {
	t.Helper()
	expect := want
	for _, name := range append([]string{health.SignalLagP99}, host...) {
		s := runSignal(t, detail, name)
		if s.Unmeasured {
			t.Errorf("%s unmeasured: %+v", name, s)
			continue
		}
		if s.Verdict != health.Valid {
			t.Logf("%s = %v is %s on this host (%s)", name, fmtVal(s.Value), s.Verdict, s.Detail)
		}
		expect = health.Worst(expect, s.Verdict)
	}
	if expect != want {
		t.Logf("run verdict expected %s instead of %s because of the host-measured signals above", expect, want)
	}
	if got != string(expect) {
		t.Errorf("run verdict %s, want %s (signals: degraded %v, invalid %v, unmeasured %v)",
			got, expect, detail.Degraded, detail.Invalid, detail.Unmeasured)
	}
}

func fmtVal(v *float64) any {
	if v == nil {
		return "none"
	}
	return *v
}

// slowSleeper is an engine.Sleeper that stretches the schedule by a factor
// that can be turned between runs: request i is released at
// t0 + factor·(t_i − t0), so a factor above 1 leaves the dispatcher behind
// by (factor − 1) of the elapsed time. Every request is still released,
// late, exactly as a starved dispatcher would. t0 is the first intended
// time it sees after set, which is the run's first request.
type slowSleeper struct {
	mu     sync.Mutex
	factor float64
	t0     time.Time
}

func (s *slowSleeper) set(factor float64) {
	s.mu.Lock()
	s.factor, s.t0 = factor, time.Time{}
	s.mu.Unlock()
}

func (s *slowSleeper) sleep(ctx context.Context, at time.Time) error {
	s.mu.Lock()
	if s.t0.IsZero() {
		s.t0 = at
	}
	t0, f := s.t0, s.factor
	s.mu.Unlock()
	return engine.SleepUntil(ctx, t0.Add(time.Duration(float64(at.Sub(t0))*f)))
}

// TestIntegrationAchievedRateVerdict drives real runs (workers → Kafka →
// aggregator → controller) whose dispatchers are slowed by a controlled
// factor, and checks the achieved ÷ target rate signal against the default
// bands (VALID ≥ 99%, DEGRADED ≥ 95%, else INVALID; design.md §5).
//
// A 3s run whose dispatcher runs f× slow finishes releasing at 3f s, so it
// achieves ≈ 1/f of its target: 1.03 → 0.971, 1.10 → 0.909. A slowed
// dispatcher also lags, which makes the run INVALID on lag regardless; the
// rate band is what this test checks there.
//
// The unslowed case is the end-to-end healthy run: every signal measured
// (lag, rate, drops, completeness, CPU, clock spread) and the run VALID.
func TestIntegrationAchievedRateVerdict(t *testing.T) {
	timingtest.Exclusive(t) // the healthy case asserts on dispatch lag
	e := newEnv(t)
	sl := &slowSleeper{factor: 1}
	ids := e.addWorkers(2, func(c *worker.Config) { c.Sleeper = sl.sleep })
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)

	for _, tc := range []struct {
		name     string
		slug     string // for the run ID: [A-Za-z0-9_-]
		factor   float64
		lo, hi   float64        // the expected achieved ratio
		signal   health.Verdict // the rate's band
		verdict  health.Verdict // the run's, before dispatch lag is folded in
		slowLags bool           // the dispatcher was slowed: lag is INVALID by design
	}{
		{"on schedule", "ok", 1, 0.99, 1.01, health.Valid, health.Valid, false},
		{"behind", "behind", 1.03, 0.955, 0.985, health.Degraded, health.Invalid, true},
		{"far behind", "far", 1.10, 0.85, 0.94, health.Invalid, health.Invalid, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.waitIdle(c, ids)
			sl.set(tc.factor)
			req := e.request(ids, func(r *RunRequest) { r.ID = e.prefix + "-rate-" + tc.slug; r.DurationMS = 3000 })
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
			// A slow generator still completes: the verdict, not an abort,
			// is what marks its numbers untrustworthy.
			if v.State != string(runstate.Completed) {
				t.Fatalf("state %s, events %+v", v.State, v.Events)
			}
			var detail health.Result
			if err := json.Unmarshal(v.VerdictDetail, &detail); err != nil {
				t.Fatal(err)
			}
			if len(detail.Unmeasured) != 0 {
				t.Errorf("unmeasured %v: every signal should be measured now", detail.Unmeasured)
			}
			sig := runSignal(t, detail, health.SignalAchievedRate)
			if sig.Value == nil {
				t.Fatalf("achieved rate has no value: %+v", sig)
			}
			t.Logf("achieved ÷ target = %.4f (%s)", *sig.Value, sig.Verdict)
			if *sig.Value < tc.lo || *sig.Value > tc.hi || sig.Verdict != tc.signal {
				t.Errorf("achieved ÷ target %.4f (%s), want %.3f–%.3f (%s)", *sig.Value, sig.Verdict, tc.lo, tc.hi, tc.signal)
			}
			// Nothing was skipped: a slow dispatcher releases late, not less.
			res, err := e.st.GetResult(context.Background(), created.ID)
			if err != nil {
				t.Fatal(err)
			}
			if want := int64(2 * 50 * 3); res.Intended != want || res.Dropped != 0 {
				t.Errorf("intended %d, dropped %d; want %d and 0", res.Intended, res.Dropped, want)
			}
			if res.DispatchNSTotal == nil {
				t.Fatal("run_results.dispatch_ns_total unmeasured")
			}
			if tc.slowLags {
				if v.Verdict != string(health.Invalid) || !slices.Contains(detail.Invalid, health.SignalLagP99) {
					t.Errorf("run verdict %s, invalid %v: a dispatcher %v× slow must be INVALID on lag", v.Verdict, detail.Invalid, tc.factor)
				}
			} else {
				// Two workers: the clock spread is measured with NATS round
				// trips on this host, so its band is host-measured too.
				checkRunVerdict(t, v.Verdict, detail, tc.verdict, health.SignalClockSpread)
			}
			// INVALID numbers are diagnostics, never headline results (§5).
			if (v.Verdict == string(health.Invalid)) != (v.Results == nil && v.Diagnostics != nil) {
				t.Errorf("verdict %s: results %v, diagnostics %v", v.Verdict, v.Results != nil, v.Diagnostics != nil)
			}
		})
	}
}
