package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/store"
	"github.com/loadforge/loadforge/internal/transport"
	"github.com/loadforge/loadforge/internal/worker"
)

func verdictDetail(t *testing.T, run store.Run) health.Result {
	t.Helper()
	var r health.Result
	if err := json.Unmarshal(run.VerdictDetail, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func signalOf(t *testing.T, r health.Result, name string) health.Signal {
	t.Helper()
	for _, s := range r.Signals {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no %s signal in %+v", name, r.Signals)
	return health.Signal{}
}

func eventsOf(evs []store.StoredEvent, kind string) []store.StoredEvent {
	return slices.DeleteFunc(slices.Clone(evs), func(e store.StoredEvent) bool { return e.Kind != kind })
}

// A RATE during a run: logged as a command and a rate_change before it is
// sent, acked by every member, applied by every worker's schedule, and the
// achieved rate is measured against the stepped schedule.
func TestRateChangeAppliedMidRun(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	id := h.create(func(r *RunRequest) { r.DurationMS = 3000 })
	h.waitState(id, runstate.Running, 10*time.Second)
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 40}); err != nil {
		t.Fatal(err)
	}
	run := h.waitTerminal(id, 20*time.Second)
	if run.State != runstate.Completed {
		t.Fatalf("state %s, reason %q", run.State, lastReason(h.events(id)))
	}
	evs := h.events(id)
	changes := eventsOf(evs, store.EventRateChange)
	if len(changes) != 1 {
		t.Fatalf("%d rate_change events, want 1", len(changes))
	}
	seqs, types := commands(evs)
	if i := slices.Index(types, "RATE"); i < 0 || seqs[i] != changes[0].CmdSeq {
		t.Fatalf("commands %v %v: the RATE was not logged under the rate_change's cmd_seq %d", seqs, types, changes[0].CmdSeq)
	}
	scheduled := 0
	for _, e := range eventsOf(evs, store.EventAck) {
		var a transport.Ack
		_ = json.Unmarshal(e.Detail, &a)
		if e.CmdSeq == changes[0].CmdSeq && a.Status == transport.StatusScheduled {
			scheduled++
		}
	}
	if scheduled != 2 {
		t.Errorf("%d scheduled acks for the RATE, want 2", scheduled)
	}
	for _, w := range h.workerIDs() {
		if f := h.finalSnapshot(id, w); f == nil || f.TargetMRate != 40_000 {
			t.Errorf("%s final snapshot %+v: want target 40000 mreq/s", w, f)
		}
	}
	res, err := h.st.GetResult(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	// 2 workers × 3s at 20/s would be 120; the step to 40/s adds more.
	if res.Intended <= 130 || res.ExpectedMReqTotal == nil {
		t.Fatalf("intended %d, expected %v: the step did not take effect", res.Intended, res.ExpectedMReqTotal)
	}
	if r := float64(res.Intended) / (float64(*res.ExpectedMReqTotal) / 1000); r < 0.97 || r > 1.03 {
		t.Errorf("achieved ÷ expected = %.4f, want ≈ 1", r)
	}
	d := verdictDetail(t, run)
	if s := signalOf(t, d, health.SignalAchievedRate); s.Unmeasured || s.Value == nil {
		t.Errorf("achieved rate %+v: want measured", s)
	}
	if s := signalOf(t, d, health.SignalProtocolViolation); s.Verdict != health.Valid {
		t.Errorf("protocol violation %+v: every worker reported the commanded rate", s)
	}
}

// A worker that refuses the RATE (here over its own rate cap, which the
// controller's limits allow) aborts the run: the rest must not carry on at
// a rate it is not running.
func TestRateNackAborts(t *testing.T) {
	h := newHarness(t, harnessOpts{workerFn: func(id string, c *worker.Config) {
		if id == "w2" {
			c.RateCap = 30
		}
	}})
	id := h.create(func(r *RunRequest) { r.DurationMS = 5000 })
	h.waitState(id, runstate.Running, 10*time.Second)
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 40}); err != nil {
		t.Fatal(err)
	}
	run := h.waitTerminal(id, 20*time.Second)
	if run.State != runstate.Aborted || run.Verdict != health.Invalid || !contains(lastReason(h.events(id)), "w2 refused RATE") {
		t.Fatalf("state %s verdict %s reason %q", run.State, run.Verdict, lastReason(h.events(id)))
	}
}

// A member that never acks the RATE aborts the run once the ack deadline,
// effective_at − RateAckMargin, has passed.
func TestRateAckMissingAborts(t *testing.T) {
	h := newHarness(t, harnessOpts{workers: 1})
	h.addGhost("g1", func(_ *ghost, c transport.Command, _ int) *transport.Ack {
		switch c.Type {
		case transport.CmdPrepare:
			return &transport.Ack{Status: transport.StatusReady}
		case transport.CmdStart:
			step := int64(0)
			return &transport.Ack{Status: transport.StatusArmed, ClockStepNS: &step}
		case transport.CmdRate:
			return nil // silent
		default:
			seq := uint64(0)
			return &transport.Ack{Status: transport.StatusStopped, FinalSeq: &seq}
		}
	})
	h.waitSeen("g1")
	id := h.create(func(r *RunRequest) { r.Workers, r.DurationMS = []string{"w1", "g1"}, 5000 })
	h.waitState(id, runstate.Running, 10*time.Second)
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 40}); err != nil {
		t.Fatal(err)
	}
	run := h.waitTerminal(id, 20*time.Second)
	if run.State != runstate.Aborted || !contains(lastReason(h.events(id)), "no RATE ack from [g1]") {
		t.Fatalf("state %s reason %q", run.State, lastReason(h.events(id)))
	}
}

// A request that would take effect too close to the end of the run is
// skipped with its reason and never sent.
func TestRateRequestTooLateIsSkipped(t *testing.T) {
	h := newHarness(t, harnessOpts{cfg: func(c *Config) { c.RateLead = 3 * time.Second }})
	id := h.create(func(r *RunRequest) { r.DurationMS = 1000 }) // RateLead alone outlasts the run
	h.waitState(id, runstate.Running, 10*time.Second)
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 40}); err != nil {
		t.Fatal(err)
	}
	run := h.waitTerminal(id, 20*time.Second)
	if run.State != runstate.Completed {
		t.Fatalf("state %s reason %q", run.State, lastReason(h.events(id)))
	}
	evs := h.events(id)
	if skipped := eventsOf(evs, store.EventRateSkipped); len(skipped) != 1 || !contains(string(skipped[0].Detail), "too close to the end") {
		t.Errorf("rate_skipped events %+v, want one, too close to the end", skipped)
	}
	if _, types := commands(evs); slices.Contains(types, "RATE") {
		t.Errorf("commands %v: a skipped request was sent", types)
	}
	if f := h.finalSnapshot(id, "w1"); f == nil || f.TargetMRate != 20_000 {
		t.Errorf("final snapshot %+v: want the configured 20000 mreq/s", f)
	}
}

// A worker whose final snapshot reports a rate other than the commanded one
// is a protocol violation, so the run is INVALID.
func TestFinalTargetRateMismatchIsInvalid(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	id := h.create()
	h.st.mu.Lock()
	h.st.rateOverride[id] = map[string]int64{"w2": 99_000}
	h.st.mu.Unlock()
	run := h.waitTerminal(id, 20*time.Second)
	if run.Verdict != health.Invalid {
		t.Fatalf("verdict %s, want INVALID", run.Verdict)
	}
	s := signalOf(t, verdictDetail(t, run), health.SignalProtocolViolation)
	if s.Verdict != health.Invalid || !contains(s.Detail, "w2") {
		t.Errorf("protocol violation %+v: want INVALID naming w2", s)
	}
}

func TestAPIRate(t *testing.T) {
	h := newHarness(t, harnessOpts{workerFn: func(id string, c *worker.Config) {
		if id == "w2" {
			c.CapacityRPS = 100 // calibrated: the API refuses a rate above it
		}
	}})
	srv := httptest.NewServer(h.c.Handler())
	t.Cleanup(srv.Close)
	id := h.create(func(r *RunRequest) { r.DurationMS = 30_000 })
	h.waitState(id, runstate.Running, 10*time.Second)
	url := srv.URL + "/runs/" + id + "/rate"
	for name, tc := range map[string]struct {
		url  string
		body any
		want int
	}{
		"unknown field":   {url, map[string]any{"rate": 10}, http.StatusBadRequest},
		"zero rate":       {url, RateRequest{RatePerWorker: 0}, http.StatusBadRequest},
		"over the cap":    {url, RateRequest{RatePerWorker: 1e6}, http.StatusUnprocessableEntity},
		"over a capacity": {url, RateRequest{RatePerWorker: 150}, http.StatusUnprocessableEntity},
		"unknown run":     {srv.URL + "/runs/nope/rate", RateRequest{RatePerWorker: 30}, http.StatusNotFound},
	} {
		var e map[string]any
		if code := doJSON(t, "POST", tc.url, tc.body, &e); code != tc.want || e["error"] == "" {
			t.Errorf("%s: %d %v, want %d", name, code, e, tc.want)
		}
	}
	var ok map[string]any
	if code := doJSON(t, "POST", url, RateRequest{RatePerWorker: 30}, &ok); code != http.StatusAccepted || ok["rate_request_id"] == nil {
		t.Fatalf("POST rate: %d %v", code, ok)
	}
	h.eventually(10*time.Second, "the RATE to be sent", func() bool { return len(eventsOf(h.events(id), store.EventRateChange)) == 1 })
	if code := doJSON(t, "POST", srv.URL+"/runs/"+id+"/stop", nil, nil); code != http.StatusAccepted {
		t.Fatalf("stop: %d", code)
	}
	h.waitTerminal(id, 15*time.Second)
	var e map[string]any
	if code := doJSON(t, "POST", url, RateRequest{RatePerWorker: 30}, &e); code != http.StatusConflict {
		t.Errorf("rate for a terminal run: %d %v, want 409", code, e)
	}
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 30}); !errors.Is(err, store.ErrStateConflict) {
		t.Errorf("RequestRate on a terminal run: %v", err)
	}
}
