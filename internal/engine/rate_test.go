package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/stubserver"
	"github.com/loadforge/loadforge/internal/timingtest"
)

// achievedExpected is Intended ÷ expected releases: the verdict's achieved
// ÷ target rate signal from snapshot version 5 (design.md §5).
func achievedExpected(iv Interval) float64 {
	if iv.ExpectedMReq <= 0 {
		return 0
	}
	return float64(iv.Intended) / (float64(iv.ExpectedMReq) / 1000)
}

// checkOnSchedule asserts a run kept to its schedule: at least 99% of
// the expected releases, and at most 2 more than expected. Integer slots
// can only round up: by one where the run ends before its schedule (the
// window is clipped to the end of the run, design.md §4.3) and by one per
// rate change (each segment has a slot at its start, §4.2).
func checkOnSchedule(t *testing.T, iv Interval, changes int) {
	t.Helper()
	exp := float64(iv.ExpectedMReq) / 1000
	if got := float64(iv.Intended); got < 0.99*exp || got > exp+1+float64(changes) {
		t.Errorf("intended %d of %.3f expected (ratio %.4f): want ≥ 99%% and at most %d over", iv.Intended, exp, achievedExpected(iv), 1+changes)
	}
}

// recordingSleeper records each intended time the dispatcher waits for and
// returns at once, so the dispatcher runs through its schedule instantly.
// It makes the schedule itself testable without any timing.
type recordingSleeper struct {
	mu  sync.Mutex
	ats []time.Time
}

func (s *recordingSleeper) sleep(ctx context.Context, at time.Time) error {
	s.mu.Lock()
	s.ats = append(s.ats, at)
	s.mu.Unlock()
	return ctx.Err()
}

func (s *recordingSleeper) times() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.ats...)
}

func instantEngine(t *testing.T, rate float64, d time.Duration, sl *recordingSleeper) *Engine {
	t.Helper()
	e, err := New(Config{
		Rate: rate, Duration: d,
		MaxInFlight: 10, QueueDepth: 10_000,
		RequestTimeout: time.Second, DrainTimeout: time.Second,
		Sleeper: sl.sleep,
	}, sleepDoer(0))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// With no rate change the dispatcher keeps exactly t_i = t0 + i/rate.
func TestScheduleUnchangedWithoutRateChange(t *testing.T) {
	sl := &recordingSleeper{}
	t0 := time.Now()
	e := instantEngine(t, 300, time.Second, sl)
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	ats := sl.times()
	sched, _ := NewSchedule(t0, 300)
	if len(ats) != 300 || res.Total.Intended != 300 {
		t.Fatalf("%d sleeps, intended %d, want 300 each", len(ats), res.Total.Intended)
	}
	for i, at := range ats {
		want := sched.At(uint64(i)) //nolint:gosec // G115: i is a non-negative index
		if !at.Equal(want) {
			t.Fatalf("request %d intended at t0+%v, want t0+%v", i, at.Sub(t0), want.Sub(t0))
		}
	}
	if m := res.Total.TargetMRate; m != 300_000 {
		t.Errorf("target = %d mreq/s, want 300000", m)
	}
}

// A step change: requests before the change keep t0 + i/r1, and from the
// change the schedule restarts at E + j/r2. Nothing is skipped or moved.
func TestScheduleSegmentsAtRateChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		r1, r2 float64
	}{
		{"step up", 100, 200},
		{"step down", 300, 50},
		{"fractional", 7, 2.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sl := &recordingSleeper{}
			t0 := time.Now().Add(time.Hour) // the change must be in the future when made
			e := instantEngine(t, tc.r1, time.Second, sl)
			at := t0.Add(500 * time.Millisecond)
			if err := e.SetRate(tc.r2, at); err != nil {
				t.Fatal(err)
			}
			res, err := e.Run(context.Background(), t0)
			if err != nil {
				t.Fatal(err)
			}
			s1, _ := NewSchedule(t0, tc.r1)
			s2, _ := NewSchedule(at, tc.r2)
			var want []time.Time
			for i := uint64(0); s1.At(i).Before(at); i++ {
				want = append(want, s1.At(i))
			}
			for j := uint64(0); s2.At(j).Before(t0.Add(time.Second)); j++ {
				want = append(want, s2.At(j))
			}
			got := sl.times()
			if len(got) != len(want) || res.Total.Intended != int64(len(want)) {
				t.Fatalf("%d releases (intended %d), want %d", len(got), res.Total.Intended, len(want))
			}
			for k := range want {
				if !got[k].Equal(want[k]) {
					t.Fatalf("request %d intended at t0+%v, want t0+%v", k, got[k].Sub(t0), want[k].Sub(t0))
				}
			}
			m2, _ := MilliRate(tc.r2)
			if res.Total.TargetMRate != m2 {
				t.Errorf("target = %d mreq/s, want %d", res.Total.TargetMRate, m2)
			}
		})
	}
}

func TestSetRateRefusals(t *testing.T) {
	cfg := Config{Rate: 100, Duration: time.Second, MaxInFlight: 1, RequestTimeout: time.Second, DrainTimeout: time.Second}
	newEng := func() *Engine {
		e, err := New(cfg, sleepDoer(0))
		if err != nil {
			t.Fatal(err)
		}
		return e
	}

	e := newEng()
	for _, tc := range []struct {
		name string
		rate float64
		at   time.Time
	}{
		{"in the past", 200, time.Now().Add(-time.Millisecond)},
		{"zero rate", 0, time.Now().Add(time.Second)},
		{"negative rate", -1, time.Now().Add(time.Second)},
	} {
		if err := e.SetRate(tc.rate, tc.at); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
	at := time.Now().Add(time.Hour)
	if err := e.SetRate(200, at); err != nil {
		t.Fatal(err)
	}
	if err := e.SetRate(300, at); err == nil {
		t.Error("a change at the same time as the previous one was accepted")
	}

	// A change accepted before Run that turns out not to be after t0 makes
	// Run refuse to start, rather than drop a rate the caller was told was
	// accepted.
	e = newEng()
	if err := e.SetRate(200, time.Now().Add(50*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), time.Now().Add(time.Second)); err == nil {
		t.Error("Run started with a rate change before t0")
	}

	// Once running: the change must lie before the end of the run and after
	// the previous one.
	e = newEng()
	t0 := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := e.Run(context.Background(), t0); err != nil {
			t.Error(err)
		}
	}()
	for {
		e.segMu.Lock()
		started := !e.t0.IsZero()
		e.segMu.Unlock()
		if started {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := e.SetRate(200, t0.Add(1500*time.Millisecond)); err == nil {
		t.Error("a change after the end of the run was accepted")
	}
	if err := e.SetRate(200, t0.Add(600*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := e.SetRate(300, t0.Add(500*time.Millisecond)); err == nil {
		t.Error("a change before the previous one was accepted")
	}
	e.Stop()
	<-done
	if err := e.SetRate(300, time.Now().Add(time.Hour)); err == nil {
		t.Error("a stopped engine accepted a rate change")
	}
}

// The expected count is the integral of the rate over the dispatch window,
// segment by segment, and the intervals' values telescope to the total.
func TestExpectedReleasesAcrossSegments(t *testing.T) {
	r := newRecorder(1)
	t0 := time.Now()
	r.start(t0, []Schedule{{t0: t0, mrate: 100_000}})
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

	iv1, _ := r.rotate(at(250)) // before the change is made
	r.addSegment(Schedule{t0: at(500), mrate: 200_000})
	iv2, _ := r.rotate(at(750))
	r.endDispatch(at(1100)) // 100ms behind the 1s schedule: the last rate continues
	iv3, _ := r.rotate(at(1300))
	iv4 := r.finish(at(1500))

	for _, c := range []struct {
		name         string
		iv           Interval
		mreq, target int64
	}{
		{"[0, 250ms) at 100/s", iv1, 25_000, 100_000},
		{"[250, 750ms) across the change", iv2, 25_000 + 50_000, 200_000},
		{"[750, 1100ms) incl. 100ms behind", iv3, 50_000 + 20_000, 200_000},
		{"drain", iv4, 0, 200_000},
	} {
		if c.iv.ExpectedMReq != c.mreq || c.iv.TargetMRate != c.target {
			t.Errorf("%s: expected %d mreq at %d mreq/s, want %d at %d", c.name, c.iv.ExpectedMReq, c.iv.TargetMRate, c.mreq, c.target)
		}
	}
	if tot := r.totals(); tot.ExpectedMReq != 170_000 || tot.TargetMRate != 200_000 {
		t.Errorf("total expected %d mreq at %d, want 170000 at 200000", tot.ExpectedMReq, tot.TargetMRate)
	}

	// Awkward rates and interval lengths: each interval is rounded, but the
	// sum is exactly the rounded integral over the whole window.
	r = newRecorder(1)
	r.start(t0, []Schedule{{t0: t0, mrate: 3_333}})
	r.addSegment(Schedule{t0: t0.Add(333_333_333), mrate: 7_777})
	var sum int64
	for k := 1; k <= 7; k++ {
		iv, _ := r.rotate(t0.Add(time.Duration(k) * 142_857_143))
		sum += iv.ExpectedMReq
	}
	r.rotateMu.Lock()
	want := r.expectedMReqLocked(t0.Add(7 * 142_857_143))
	r.rotateMu.Unlock()
	if sum != want {
		t.Errorf("intervals sum to %d mreq, the window's integral is %d", sum, want)
	}
}

// A dispatcher sleeping towards a slow-rate slot must wake for a change
// that starts sooner, or the new segment's first requests would be
// released late.
func TestRateChangeWakesSleepingDispatcher(t *testing.T) {
	timingtest.Exclusive(t) // asserts on dispatch lag
	t0 := time.Now().Add(startLead)
	e, err := New(Config{
		Rate: 1, Duration: 1500 * time.Millisecond,
		MaxInFlight: 50, QueueDepth: 200,
		RequestTimeout: time.Second, DrainTimeout: time.Second,
	}, sleepDoer(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	// Slot 0 is at t0, slot 1 at t0+1s. The change to 100/s at t0+300ms is
	// made at t0+100ms, while the dispatcher sleeps towards t0+1s.
	setErr := make(chan error, 1)
	tm := time.AfterFunc(time.Until(t0.Add(100*time.Millisecond)), func() {
		setErr <- e.SetRate(100, t0.Add(300*time.Millisecond))
	})
	defer tm.Stop()
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-setErr; err != nil {
		t.Fatal(err)
	}
	tot := res.Total
	if tot.Intended != 1+120 {
		t.Errorf("intended = %d, want 121 (slot 0, then 120 at 100/s from 300ms)", tot.Intended)
	}
	if max := dur(tot.DispatchLag.Max()); max > 50*time.Millisecond {
		t.Errorf("dispatch lag max = %v: the dispatcher slept through the rate change", max)
	}
	checkOnSchedule(t, tot, 1)
}

// A real step up and a real step down mid-run: the dispatcher keeps to both
// rates, the expected count follows the change, and the achieved rate stays
// ≈ 1, where config rate × window would be far off.
func TestRateStepMidRun(t *testing.T) {
	timingtest.Exclusive(t) // asserts the window ends within healthy lag
	for _, tc := range []struct {
		name   string
		r1, r2 float64
	}{
		{"up", 100, 300},
		{"down", 300, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const duration = 2 * time.Second
			t0 := time.Now().Add(startLead)
			e, err := New(Config{
				Rate: tc.r1, Duration: duration,
				MaxInFlight: 100, QueueDepth: 1000,
				RequestTimeout: time.Second, DrainTimeout: time.Second,
			}, sleepDoer(2*time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			setErr := make(chan error, 1)
			tm := time.AfterFunc(time.Until(t0.Add(500*time.Millisecond)), func() {
				setErr <- e.SetRate(tc.r2, t0.Add(time.Second))
			})
			defer tm.Stop()
			rotated := rotateOnGrid(e, t0, 250*time.Millisecond)
			res, err := e.Run(context.Background(), t0)
			if err != nil {
				t.Fatal(err)
			}
			if err := <-setErr; err != nil {
				t.Fatal(err)
			}
			ivs := append(<-rotated, res.Final)
			checkWindows(t, ivs, res.Total)
			var sum int64
			for _, iv := range ivs {
				sum += iv.ExpectedMReq
			}
			tot := res.Total
			if sum != tot.ExpectedMReq {
				t.Errorf("intervals' expected releases sum to %d mreq, total %d", sum, tot.ExpectedMReq)
			}
			want := int64(tc.r1 + tc.r2) // 1s at each rate
			if tot.Intended != want {
				t.Errorf("intended = %d, want %d", tot.Intended, want)
			}
			checkOnSchedule(t, tot, 1)
			if r := achieved(tot, tc.r1); r > 0.9 && r < 1.1 {
				t.Errorf("config rate × window gives %.4f: the step should have thrown it off", r)
			}
			m2, _ := MilliRate(tc.r2)
			if tot.TargetMRate != m2 {
				t.Errorf("target = %d, want %d", tot.TargetMRate, m2)
			}
			if lag := p(tot.DispatchLag, 99); lag > healthyLagP99 {
				t.Errorf("dispatch lag p99 = %v, want ≤ %v", lag, healthyLagP99)
			}
		})
	}
}

// A dispatcher that runs 10% slow across a step up still releases every
// request, and the achieved rate against the stepped schedule falls below
// the DEGRADED bound.
func TestSlowDispatcherAcrossRateChange(t *testing.T) {
	const duration = time.Second
	t0 := time.Now().Add(startLead)
	e, err := New(Config{
		Rate: 100, Duration: duration,
		MaxInFlight: 50, QueueDepth: 500,
		RequestTimeout: time.Second, DrainTimeout: time.Second,
		Sleeper: func(ctx context.Context, at time.Time) error {
			return SleepUntil(ctx, t0.Add(at.Sub(t0)*11/10))
		},
	}, sleepDoer(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetRate(200, t0.Add(500*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	tot := res.Total
	if tot.Intended != 150 {
		t.Errorf("intended = %d, want 150: a slow dispatcher must not skip requests", tot.Intended)
	}
	// Last release ≈ 1.1 × 0.995s: expected ≈ 50 + 100 + 200 × 0.0945 ≈ 169.
	if r := achievedExpected(tot); r >= 0.95 || r < 0.8 {
		t.Errorf("achieved ÷ expected = %.4f, want ≈ 0.89 (below 0.95)", r)
	}
}

// The coordinated-omission standard case across a rate change: the target
// stalls for 2s spanning a step from 100/s to 200/s. Every request
// intended during the stall, at both rates, is released on schedule and
// records its full wait, and the stall does not lower the achieved rate.
func TestStallAcrossRateChange_RecordedAtBothRates(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~6s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag
	const (
		duration = 4 * time.Second
		stallAt  = 1 * time.Second
		changeAt = 2 * time.Second // inside the stall [1s, 3s)
	)
	t0 := time.Now().Add(100 * time.Millisecond)
	stub := stubserver.New(coLatency)
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	timer := time.AfterFunc(time.Until(t0.Add(stallAt)), func() { stub.Stall(coStall) })
	t.Cleanup(func() { timer.Stop() })

	e, err := New(Config{
		Rate: 100, Duration: duration,
		MaxInFlight: 1000, QueueDepth: 0,
		RequestTimeout: 10 * time.Second, DrainTimeout: 10 * time.Second,
	}, &HTTPDoer{Client: newClient(t), Method: http.MethodGet, URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetRate(200, t0.Add(changeAt)); err != nil {
		t.Fatal(err)
	}
	rotated := rotateOnGrid(e, t0, time.Second)
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	checkAccounting(t, res.Total)
	rot := <-rotated
	merged := checkIntervalsCoverRun(t, t0, rot, res)
	checkWindows(t, append(rot, res.Final), res.Total)

	const want = 100*2 + 200*2
	if merged.Intended != want || merged.OK != want {
		t.Errorf("intended=%d ok=%d, want %d each", merged.Intended, merged.OK, want)
	}
	// Requests intended in [1s, 3s) complete at 3s: 100 at 100/s with
	// latency 1–2s, then 200 at 200/s with latency 0–1s.
	if n := countAtLeast(merged.Latency, time.Second); n < 95 {
		t.Errorf("%d requests ≥ 1s, want ≈ 100: the stall before the change is hidden", n)
	}
	if n := countAtLeast(merged.Latency, 100*time.Millisecond); n < 95+180 {
		t.Errorf("%d requests ≥ 100ms, want ≈ 280: the stall after the change is hidden", n)
	}
	if max := dur(merged.Latency.Max()); max < 1950*time.Millisecond || max > 2200*time.Millisecond {
		t.Errorf("latency max = %v, want ≈ 2s", max)
	}
	checkOnSchedule(t, merged, 1) // the stall must not lower the rate
	if lag := p(merged.DispatchLag, 99); lag > healthyLagP99 {
		t.Errorf("dispatch lag p99 = %v, want ≤ %v", lag, healthyLagP99)
	}
	t.Logf("stall across change: p99=%v max=%v ≥1s=%d achieved=%.4f",
		p(merged.Latency, 99), dur(merged.Latency.Max()), countAtLeast(merged.Latency, time.Second), achievedExpected(merged))
}
