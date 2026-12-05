//go:build integration

package controlplane

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/store"
	"github.com/loadforge/loadforge/internal/timingtest"
	"github.com/loadforge/loadforge/internal/worker"
)

// TestIntegrationRateChange drives real runs (workers → Kafka → aggregator
// → controller) whose rate steps from 50/s to 100/s per worker through
// POST /runs/{id}/rate, and checks that the achieved ÷ target rate follows
// the stepped schedule (snapshot version 5) rather than the configured
// rate.
//
// "step across a stall" is the coordinated-omission case for RATE: the
// target stalls for 2s spanning the change, so requests intended at both
// rates wait for it. Their latency must cover the stall, and the stall must
// not lower the achieved rate. "step, dispatcher slow" runs 3% slow, so it
// achieves ≈ 0.97 of the stepped schedule: DEGRADED.
func TestIntegrationRateChange(t *testing.T) {
	timingtest.Exclusive(t) // asserts on dispatch lag in the healthy case
	e := newEnv(t)
	sl := &slowSleeper{factor: 1}
	ids := e.addWorkers(2, func(c *worker.Config) { c.Sleeper = sl.sleep })
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)

	const (
		r1, r2   = 50.0, 100.0
		duration = 6 * time.Second
		stall    = 2 * time.Second
	)
	for _, tc := range []struct {
		name, slug string
		factor     float64
		stall      bool
		lo, hi     float64
		signal     health.Verdict
	}{
		{"step across a stall", "stall", 1, true, 0.99, 1.01, health.Valid},
		{"step, dispatcher slow", "slow", 1.03, false, 0.955, 0.985, health.Degraded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.waitIdle(c, ids)
			sl.set(tc.factor)
			req := e.request(ids, func(r *RunRequest) {
				r.ID, r.RatePerWorker, r.DurationMS = e.prefix+"-step-"+tc.slug, r1, duration.Milliseconds()
			})
			var created struct{ ID, Error string }
			if code := doJSON(t, "POST", api.URL+"/runs", req, &created); code != http.StatusAccepted {
				t.Fatalf("POST /runs: %d %s", code, created.Error)
			}
			id := created.ID
			until(t, 20*time.Second, "RUNNING", func() bool { return e.state(id) == runstate.Running })
			// t0 is StartLead after RUNNING. At ≈ t0+1s ask for the step,
			// which takes effect RateLead later (≈ t0+3s); at ≈ t0+2s stall
			// the target for 2s, across the change.
			time.Sleep(itConfig().StartLead + time.Second)
			var accepted map[string]any
			if code := doJSON(t, "POST", api.URL+"/runs/"+id+"/rate", RateRequest{RatePerWorker: r2}, &accepted); code != http.StatusAccepted {
				t.Fatalf("POST rate: %d %v", code, accepted)
			}
			if tc.stall {
				time.Sleep(time.Second)
				e.stub.Stall(stall)
			}

			var v RunView
			until(t, 60*time.Second, "a verdict", func() bool {
				v = RunView{}
				doJSON(t, "GET", api.URL+"/runs/"+id, nil, &v)
				return v.Verdict != ""
			})
			if v.State != string(runstate.Completed) {
				t.Fatalf("state %s, events %+v", v.State, v.Events)
			}
			var detail health.Result
			if err := json.Unmarshal(v.VerdictDetail, &detail); err != nil {
				t.Fatal(err)
			}
			if len(detail.Unmeasured) != 0 {
				t.Errorf("unmeasured %v", detail.Unmeasured)
			}
			if s := runSignal(t, detail, health.SignalProtocolViolation); s.Verdict != health.Valid {
				t.Errorf("protocol violation %+v: every worker must report the commanded rate", s)
			}

			// What the stepped schedule called for, from the controller's
			// own records: t0 (start_at) and effective_at, both taken from
			// one controller's clock readings.
			t0, eff := runTimes(t, e.st, id)
			at := eff.Sub(t0)
			if at < 2*time.Second || at > 4*time.Second {
				t.Fatalf("the change took effect at t0+%v, want ≈ t0+3s", at)
			}
			perWorker := math.Ceil(r1*at.Seconds()) + math.Ceil(r2*(duration-at).Seconds())
			res, err := e.st.GetResult(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if want := 2 * perWorker; math.Abs(float64(res.Intended)-want) > 4 || res.Dropped != 0 {
				t.Errorf("intended %d, dropped %d; want ≈ %.0f (2 × %.0f at 50/s, then 100/s from t0+%v) and 0",
					res.Intended, res.Dropped, want, perWorker, at)
			}
			if res.ExpectedMReqTotal == nil || res.DispatchNSTotal == nil {
				t.Fatalf("expected %v, window %v: unmeasured", res.ExpectedMReqTotal, res.DispatchNSTotal)
			}
			// The configured-rate denominator of version 4 would score this
			// run far above 1: the stepped one is what makes it right.
			if old := float64(res.Intended) / (r1 * time.Duration(*res.DispatchNSTotal).Seconds()); old < 1.2 {
				t.Errorf("config rate × window gives %.3f; the step should have thrown it off", old)
			}
			sig := runSignal(t, detail, health.SignalAchievedRate)
			if sig.Value == nil {
				t.Fatalf("achieved rate has no value: %+v", sig)
			}
			t.Logf("achieved ÷ target = %.4f (%s), %s", *sig.Value, sig.Verdict, sig.Detail)
			if *sig.Value < tc.lo || *sig.Value > tc.hi || sig.Verdict != tc.signal {
				t.Errorf("achieved ÷ target %.4f (%s), want %.3f–%.3f (%s)", *sig.Value, sig.Verdict, tc.lo, tc.hi, tc.signal)
			}

			if tc.stall {
				// The stall is recorded in full at both rates: every
				// request intended during it waited for it.
				r := v.Results
				if r == nil {
					t.Fatalf("no results: verdict %s, invalid %v", v.Verdict, detail.Invalid)
				}
				if r.MaxUS < (stall - 20*time.Millisecond).Microseconds() {
					t.Errorf("max %dµs hides the %v stall", r.MaxUS, stall)
				}
				// A third of the requests (1s at 50/s, 1s at 100/s, of 450
				// per worker) were intended during the stall.
				if r.P99US < (1500 * time.Millisecond).Microseconds() {
					t.Errorf("p99 %dµs does not reflect the stall", r.P99US)
				}
				checkRunVerdict(t, v.Verdict, detail, health.Valid, health.SignalCPU, health.SignalClockSpread)
			}
		})
	}
}

// runTimes reads a run's t0 (the RUNNING transition's start_at) and its one
// rate change's effective_at.
func runTimes(t *testing.T, st *store.Store, id string) (t0, eff time.Time) {
	t.Helper()
	evs, err := st.Events(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		if ev.ToState == runstate.Running {
			var d struct {
				StartAt time.Time `json:"start_at"`
			}
			if err := json.Unmarshal(ev.Detail, &d); err != nil {
				t.Fatal(err)
			}
			t0 = d.StartAt
		}
	}
	changes, err := st.RateChanges(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if t0.IsZero() || len(changes) != 1 {
		t.Fatalf("start_at %v, %d rate changes: want one of each", t0, len(changes))
	}
	return t0, changes[0].EffectiveAt
}
